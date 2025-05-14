use crate::{
    error_code::{ErrorCode, OwnedErrorCode},
    future::WithPollTimer,
    serde_str::Serde,
    stream::from_unsend_iterator,
};
use dashmap::DashMap;
use fjall::{Config, Slice, TransactionalKeyspace, TransactionalPartitionHandle};
use futures_core::stream::LocalBoxStream;
use path_gen::{PathField, PathGen, PathItem, PathNode};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use url::Url;
use uuid::Uuid;

use super::{
    metrics::{PopMetricsGuard, PushMetricsGuard, WaitMetricsGuard},
    notification_map::NotificationMap,
    Alias, AliasAccessRepo, AliasAlreadyExists, AliasRepo, BaseRepo, DeleteToken, Details,
    DetailsRepo, FullRepo, Hash, HashAlreadyExists, HashPage, HashRepo, JobId, JobResult,
    NotificationEntry, OrderedHash, ProxyAlreadyExists, ProxyRepo, QueueRepo, RepoError,
    SettingsRepo, StoreMigrationRepo, UploadId, UploadRepo, UploadResult, VariantAccessRepo,
    VariantAlreadyExists, VariantRepo,
};

mod alias;
mod bidirectional_mapping;
mod delete_token;
mod hash;
mod hash_variant;
mod job_key;
mod ordered_hash;
mod timestamp;
mod tree;
mod variant;

use bidirectional_mapping::{Mapping, MappingAlreadyExists};
use hash_variant::HashVariant;
use job_key::QueueJobKey;
use timestamp::Timestamp;
use tree::Mapping as _;
use variant::Variant;

#[derive(Clone)]
pub(crate) struct FjallRepo {
    inner: Arc<FjallInner>,
}

#[derive(Clone)]
struct FjallInner {
    partition: TransactionalPartitionHandle,
    upload_notifications: NotificationMap,
    job_notifications: NotificationMap,
    details: TransactionalPartitionHandle,
    migrated_identifiers: TransactionalPartitionHandle,
    variant_notifications: NotificationMap,
    variant_process_map: DashMap<(Hash, String), time::OffsetDateTime>,
    healthz: TransactionalPartitionHandle,
    healthz_count: Arc<AtomicU64>,
    db: TransactionalKeyspace,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum FjallError {
    #[error("Error in fjall")]
    Fjall(#[from] fjall::Error),

    #[error("Error encoding or decoding job data")]
    Job(#[source] serde_json::Error),

    #[error("Error encoding or decoding details data")]
    Details(#[source] serde_json::Error),
}

impl FjallError {
    pub(super) const fn error_code(&self) -> ErrorCode {
        match self {
            Self::Fjall(_) => ErrorCode::FJALL_ERROR,
            Self::Details(_) => ErrorCode::EXTRACT_DETAILS,
            Self::Job(_) => ErrorCode::EXTRACT_JOB,
        }
    }
}

type HashBounds = (std::ops::Bound<Created>, std::ops::Bound<Created>);

struct Created(Timestamp);
impl<'a> PathItem<'a> for Created {
    type Error = <Timestamp as PathItem<'a>>::Error;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Timestamp::parse(bytes).map(Created)
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        self.0.to_bytes()
    }
}
impl<'a> PathNode<'a> for Created {
    const NAME: &'static [u8] = b"created";
}

struct HashCreatedMapping;
impl Mapping for HashCreatedMapping {
    type Key = Hash;
    type Value = Created;
}

impl FjallRepo {
    #[tracing::instrument]
    pub(crate) fn build(mut path: PathBuf) -> color_eyre::Result<Self> {
        path.push("v0.5.18");

        let db = Config::new(path).open_transactional()?;

        if db.partition_count() == 0 {
            tracing::info!("No existing Fjall database found, creating an empty Fjall repo");
        }

        Ok(Self {
            inner: Arc::new(FjallInner {
                partition: db.open_partition("fjall-partition", Default::default())?,
                upload_notifications: NotificationMap::new(),
                job_notifications: NotificationMap::new(),
                details: db.open_partition("details", Default::default())?,
                migrated_identifiers: db
                    .open_partition("migrated-identifiers", Default::default())?,
                variant_notifications: NotificationMap::new(),
                variant_process_map: DashMap::new(),
                healthz: db.open_partition("healthz", Default::default())?,
                healthz_count: Arc::new(AtomicU64::new(0)),
                db,
            }),
        })
    }

    async fn op<F, Out>(&self, function: F) -> Result<Out, RepoError>
    where
        F: FnOnce(&FjallInner) -> Result<Out, FjallError> + Send + 'static,
        Out: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);

        crate::sync::spawn_blocking("fjall-io", move || (function)(&inner))
            .await
            .map_err(|_| RepoError::Canceled)?
            .map_err(RepoError::FjallError)
    }

    async fn bounded_hashes(
        &self,
        page_range: HashBounds,
        prev_range: Option<HashBounds>,
        limit: usize,
    ) -> Result<HashPage, RepoError> {
        self.op(move |inner| {
            let created_mapping = HashCreatedMapping.bidirectional(&inner.partition);

            let tx = inner.db.read_tx();

            let page_iter = created_mapping.range_by_value(&tx, page_range);

            let page_iter = page_iter
                .rev()
                .map(|res| {
                    res.map(|(hash, Created(Timestamp(timestamp, ..)))| OrderedHash {
                        hash,
                        timestamp,
                    })
                })
                .take(limit + 1);

            let prev = prev_range
                .and_then(|prev_range| {
                    created_mapping
                        .range_by_value(&tx, prev_range)
                        .map(|res| {
                            res.map(|(hash, Created(Timestamp(timestamp, ..)))| OrderedHash {
                                hash,
                                timestamp,
                            })
                        })
                        .take(limit + 1)
                        .last()
                })
                .transpose()?;

            let mut hashes = page_iter.collect::<Result<Vec<_>, _>>()?;

            let next = if hashes.len() > limit {
                hashes.pop()
            } else {
                None
            };

            let prev = if prev.as_ref() == hashes.first() {
                None
            } else {
                prev
            };

            Ok(HashPage {
                limit,
                prev: prev.map(|OrderedHash { hash, .. }| hash),
                next: next.map(|OrderedHash { hash, .. }| hash),
                hashes: hashes
                    .into_iter()
                    .map(|OrderedHash { hash, .. }| hash)
                    .collect(),
            })
        })
        .await
    }
}

impl BaseRepo for FjallRepo {}

#[async_trait::async_trait(?Send)]
impl FullRepo for FjallRepo {
    async fn health_check(&self) -> Result<(), RepoError> {
        self.op(|inner| {
            let next = inner.healthz_count.fetch_add(1, Ordering::Relaxed);
            let mut tx = inner.db.write_tx();

            tx.insert(&inner.healthz, "healthz", next.to_be_bytes());

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

struct ProxyKey(Url);
#[derive(Debug, thiserror::Error)]
#[error("Error parsing proxy key")]
struct ProxyKeyError;

impl<'a> PathItem<'a> for ProxyKey {
    type Error = ProxyKeyError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_str().as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let s = std::str::from_utf8(&bytes).map_err(|_| ProxyKeyError)?;

        let url = Url::parse(s).map_err(|_| ProxyKeyError)?;

        Ok(Self(url))
    }
}

impl<'a> PathNode<'a> for ProxyKey {
    const NAME: &'static [u8] = b"proxy";
}

struct ProxyMapping;

impl Mapping for ProxyMapping {
    type Key = ProxyKey;
    type Value = Alias;
}

#[async_trait::async_trait(?Send)]
impl ProxyRepo for FjallRepo {
    async fn relate_url(
        &self,
        url: Url,
        alias: Alias,
    ) -> Result<Result<(), ProxyAlreadyExists>, RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            let mapping = ProxyMapping.bidirectional(&inner.partition);

            match mapping.insert_unique(&mut tx, ProxyKey(url), alias)? {
                Ok(()) => {
                    tx.commit()?;
                    Ok(Ok(()))
                }
                Err(MappingAlreadyExists) => {
                    tx.rollback();
                    Ok(Err(ProxyAlreadyExists))
                }
            }
        })
        .await
    }

    async fn related(&self, url: Url) -> Result<Option<Alias>, RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let mapping = ProxyMapping.bidirectional(&inner.partition);

            let alias = mapping.get(&tx, ProxyKey(url))?;

            Ok(alias)
        })
        .await
    }

    async fn remove_relation(&self, alias: Alias) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            let mapping = ProxyMapping.bidirectional(&inner.partition);

            mapping.remove_by_value(&mut tx, alias)?;

            Ok(())
        })
        .await
    }
}

struct Accessed(Timestamp);
impl<'a> PathItem<'a> for Accessed {
    type Error = <Timestamp as PathItem<'a>>::Error;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        self.0.to_bytes()
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Timestamp::parse(bytes).map(Self)
    }
}
impl<'a> PathNode<'a> for Accessed {
    const NAME: &'static [u8] = b"accessed";
}

struct AliasAccessMapping;
impl Mapping for AliasAccessMapping {
    type Key = Alias;
    type Value = Accessed;
}

#[async_trait::async_trait(?Send)]
impl AliasAccessRepo for FjallRepo {
    #[tracing::instrument(level = "debug", skip(self))]
    async fn set_accessed_alias(
        &self,
        alias: Alias,
        accessed: time::OffsetDateTime,
    ) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mapping = AliasAccessMapping.bidirectional(&inner.partition);
            let value = Accessed(Timestamp(accessed, alias.to_bytes()));

            let mut tx = inner.db.write_tx();

            mapping.overwrite(&mut tx, alias, value)?;

            Ok(())
        })
        .await
    }

    async fn alias_accessed_at(
        &self,
        alias: Alias,
    ) -> Result<Option<time::OffsetDateTime>, RepoError> {
        self.op(move |inner| {
            let mapping = AliasAccessMapping.bidirectional(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = mapping.get(&tx, alias)?;

            Ok(opt.map(|Accessed(Timestamp(accessed, ..))| accessed))
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn older_aliases(
        &self,
        timestamp: time::OffsetDateTime,
    ) -> Result<LocalBoxStream<'static, Result<Alias, RepoError>>, RepoError> {
        use std::ops::Bound;

        let inner = Arc::clone(&self.inner);

        Ok(Box::pin(from_unsend_iterator(
            move || {
                let mapping = AliasAccessMapping.bidirectional(&inner.partition);

                let accessed = Accessed(Timestamp(timestamp, vec![]));

                let tx = inner.db.read_tx();

                mapping
                    .range_by_value(&tx, (Bound::Unbounded, Bound::Included(accessed)))
                    .map(|res| {
                        res.map(|(k, _)| k)
                            .map_err(FjallError::from)
                            .map_err(RepoError::FjallError)
                    })
            },
            8,
        )))
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn remove_alias_access(&self, alias: Alias) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mapping = AliasAccessMapping.bidirectional(&inner.partition);

            let mut tx = inner.db.write_tx();

            mapping.remove(&mut tx, alias)?;

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

struct VariantAccessMapping;
impl Mapping for VariantAccessMapping {
    type Key = HashVariant;
    type Value = Accessed;
}

#[async_trait::async_trait(?Send)]
impl VariantAccessRepo for FjallRepo {
    #[tracing::instrument(level = "debug", skip(self))]
    async fn set_accessed_variant(
        &self,
        hash: Hash,
        variant: String,
        accessed: time::OffsetDateTime,
    ) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mapping = VariantAccessMapping.bidirectional(&inner.partition);

            let key = HashVariant(hash, variant);
            let value = Accessed(Timestamp(accessed, key.to_bytes().to_vec()));

            let mut tx = inner.db.write_tx();

            mapping.overwrite(&mut tx, key, value)?;

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn variant_accessed_at(
        &self,
        hash: Hash,
        variant: String,
    ) -> Result<Option<time::OffsetDateTime>, RepoError> {
        self.op(move |inner| {
            let mapping = VariantAccessMapping.bidirectional(&inner.partition);

            let key = HashVariant(hash, variant);

            let tx = inner.db.read_tx();

            let opt = mapping.get(&tx, key)?;

            Ok(opt.map(|Accessed(Timestamp(accessed, ..))| accessed))
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn older_variants(
        &self,
        timestamp: time::OffsetDateTime,
    ) -> Result<LocalBoxStream<'static, Result<(Hash, String), RepoError>>, RepoError> {
        use std::ops::Bound;

        let inner = Arc::clone(&self.inner);

        Ok(Box::pin(from_unsend_iterator(
            move || {
                let mapping = VariantAccessMapping.bidirectional(&inner.partition);

                let accessed = Accessed(Timestamp(timestamp, vec![]));

                let tx = inner.db.read_tx();

                mapping
                    .range_by_value(&tx, (Bound::Unbounded, Bound::Included(accessed)))
                    .map(|res| {
                        res.map(|(k, _)| k)
                            .map_err(FjallError::from)
                            .map_err(RepoError::FjallError)
                            .map(|HashVariant(hash, variant)| (hash, variant))
                    })
            },
            8,
        )))
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn remove_variant_access(&self, hash: Hash, variant: String) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mapping = VariantAccessMapping.bidirectional(&inner.partition);

            let key = HashVariant(hash, variant);

            let mut tx = inner.db.write_tx();

            mapping.remove(&mut tx, key)?;

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
enum InnerUploadResult {
    Success {
        alias: Serde<Alias>,
        token: Serde<DeleteToken>,
    },
    Failure {
        message: String,
        code: OwnedErrorCode,
    },
}

impl From<UploadResult> for InnerUploadResult {
    fn from(u: UploadResult) -> Self {
        match u {
            UploadResult::Success { alias, token } => InnerUploadResult::Success {
                alias: Serde::new(alias),
                token: Serde::new(token),
            },
            UploadResult::Failure { message, code } => InnerUploadResult::Failure { message, code },
        }
    }
}

impl From<InnerUploadResult> for UploadResult {
    fn from(i: InnerUploadResult) -> Self {
        match i {
            InnerUploadResult::Success { alias, token } => UploadResult::Success {
                alias: Serde::into_inner(alias),
                token: Serde::into_inner(token),
            },
            InnerUploadResult::Failure { message, code } => UploadResult::Failure { message, code },
        }
    }
}

#[derive(Clone, Copy)]
struct UploadKey(UploadId);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing upload key")]
struct UploadKeyError;

impl<'a> PathItem<'a> for UploadKey {
    type Error = UploadKeyError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let id = Uuid::from_slice(&bytes).map_err(|_| UploadKeyError)?;

        Ok(UploadKey(UploadId { id }))
    }
}

impl<'a> PathNode<'a> for UploadKey {
    const NAME: &'static [u8] = b"upload-id";
}

#[derive(Clone, Copy)]
struct ResultField;
#[derive(Debug, thiserror::Error)]
#[error("Error parsing result field")]
struct ResultFieldError;

impl<'a> PathItem<'a> for ResultField {
    type Error = ResultFieldError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(b"result")
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] == b"result" {
            Ok(ResultField)
        } else {
            Err(ResultFieldError)
        }
    }
}
impl<'a> PathField<'a> for ResultField {}

enum UploadValue {
    Pending,
    Result(InnerUploadResult),
}

#[derive(Debug, thiserror::Error)]
#[error("Error parsing upload result")]
struct UploadValueError;

impl<'a> PathItem<'a> for UploadValue {
    type Error = UploadValueError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::Pending => std::borrow::Cow::Borrowed(b"1"),
            Self::Result(upload_result) => {
                let bytes = serde_json::to_vec(upload_result).expect("serialize json");
                std::borrow::Cow::Owned(bytes)
            }
        }
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] == b"1" {
            Ok(Self::Pending)
        } else {
            let inner = serde_json::from_slice(&bytes).map_err(|_| UploadValueError)?;

            Ok(Self::Result(inner))
        }
    }
}

#[async_trait::async_trait(?Send)]
impl UploadRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self))]
    async fn create_upload(&self) -> Result<UploadId, RepoError> {
        self.op(move |inner| {
            let upload_id = UploadId::generate();

            let mut tx = inner.db.write_tx();

            let key = PathGen
                .push(UploadKey(upload_id))
                .field(ResultField)
                .to_bytes();
            let value = UploadValue::Pending.to_bytes();

            tx.insert(&inner.partition, key, value.into_owned());

            tx.commit()?;

            Ok(upload_id)
        })
        .await
    }

    #[tracing::instrument(skip(self))]
    async fn wait(&self, upload_id: UploadId) -> Result<UploadResult, RepoError> {
        let guard = WaitMetricsGuard::guard();

        loop {
            tracing::trace!("wait: looping");

            let mut interest = self
                .inner
                .upload_notifications
                .register_interest(Arc::from(upload_id.to_string()));
            let notified = interest.notified_timeout(Duration::from_secs(5));

            let maybe_result = self
                .op(move |inner| {
                    let tx = inner.db.read_tx();
                    let key = PathGen
                        .push(UploadKey(upload_id))
                        .field(ResultField)
                        .to_bytes();

                    let maybe_slice = tx.get(&inner.partition, key)?;

                    if let Some(slice) = maybe_slice {
                        match UploadValue::parse(std::borrow::Cow::Borrowed(&slice)) {
                            Ok(UploadValue::Pending) | Err(_) => Ok(Ok(None)),
                            Ok(UploadValue::Result(inner)) => Ok(Ok(Some(inner))),
                        }
                    } else {
                        Ok(Err(RepoError::AlreadyClaimed))
                    }
                })
                .await??;

            match maybe_result {
                Some(result) => {
                    guard.disarm();
                    return Ok(result.into());
                }
                None => match notified.await {
                    Ok(()) => tracing::debug!("Notified"),
                    Err(_) => tracing::trace!("Timed out"),
                },
            }
        }
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn claim(&self, upload_id: UploadId) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            let key = PathGen
                .push(UploadKey(upload_id))
                .field(ResultField)
                .to_bytes();

            tx.remove(&inner.partition, key);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self, result))]
    async fn complete_upload(
        &self,
        upload_id: UploadId,
        result: UploadResult,
    ) -> Result<(), RepoError> {
        self.op(move |inner| {
            let key = PathGen
                .push(UploadKey(upload_id))
                .field(ResultField)
                .to_bytes();

            let value = UploadValue::Result(result.into()).to_bytes().into_owned();

            let mut tx = inner.db.write_tx();

            tx.insert(&inner.partition, key, value);

            tx.commit()?;

            inner.upload_notifications.notify(&upload_id.to_string());

            Ok(())
        })
        .await
    }
}

enum JobState {
    Pending,
    Running([u8; 24]),
}

impl JobState {
    const fn pending() -> Self {
        Self::Pending
    }

    fn running(worker_id: Uuid) -> Self {
        let first_eight = time::OffsetDateTime::now_utc()
            .unix_timestamp()
            .to_be_bytes();

        let next_sixteen = worker_id.into_bytes();

        let mut bytes = [0u8; 24];

        bytes[0..8]
            .iter_mut()
            .zip(&first_eight)
            .for_each(|(dest, src)| *dest = *src);

        bytes[8..24]
            .iter_mut()
            .zip(&next_sixteen)
            .for_each(|(dest, src)| *dest = *src);

        Self::Running(bytes)
    }

    const fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Pending => b"pend",
            Self::Running(ref bytes) => bytes,
        }
    }

    fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes == b"pend" {
            Some(JobState::Pending)
        } else {
            let bytes = bytes.try_into().ok()?;

            Some(JobState::Running(bytes))
        }
    }

    const fn is_pending(&self) -> bool {
        matches!(self, Self::Pending)
    }

    fn timestamp(&self) -> Option<time::OffsetDateTime> {
        match self {
            Self::Pending => None,
            Self::Running(ref bytes) => {
                let unix_timestamp =
                    i64::from_be_bytes(bytes[0..8].try_into().expect("Verified length"));

                let timestamp = time::OffsetDateTime::from_unix_timestamp(unix_timestamp)
                    .expect("Valid Timestamp");

                Some(timestamp)
            }
        }
    }

    fn is_older_than(&self, duration: time::Duration, now: time::OffsetDateTime) -> bool {
        matches!(self.timestamp(), Some(timestamp) if timestamp.saturating_add(duration) < now)
    }
}

#[derive(Clone)]
struct JobField;
#[derive(Debug, thiserror::Error)]
#[error("Error parsing job field")]
struct JobFieldError;

impl<'a> PathItem<'a> for JobField {
    type Error = JobFieldError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(b"job")
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] == b"job" {
            Ok(JobField)
        } else {
            Err(JobFieldError)
        }
    }
}
impl<'a> PathField<'a> for JobField {}

#[derive(Clone)]
struct StateField;
#[derive(Debug, thiserror::Error)]
#[error("Error parsing state field")]
struct StateFieldError;

impl<'a> PathItem<'a> for StateField {
    type Error = StateFieldError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(b"state")
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] == b"state" {
            Ok(StateField)
        } else {
            Err(StateFieldError)
        }
    }
}
impl<'a> PathField<'a> for StateField {}

#[derive(Clone)]
struct RetriesField;
#[derive(Debug, thiserror::Error)]
#[error("Error parsing retries field")]
struct RetriesFieldError;

impl<'a> PathItem<'a> for RetriesField {
    type Error = RetriesFieldError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(b"retries")
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] == b"retries" {
            Ok(RetriesField)
        } else {
            Err(RetriesFieldError)
        }
    }
}
impl<'a> PathField<'a> for RetriesField {}

#[derive(Clone)]
enum QueueKey<'a> {
    New(&'static str),
    Existing(std::borrow::Cow<'a, [u8]>),
}

impl<'a> PathItem<'a> for QueueKey<'a> {
    type Error = std::convert::Infallible;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::New(queue) => std::borrow::Cow::Borrowed(queue.as_bytes()),
            Self::Existing(existing) => std::borrow::Cow::Borrowed(existing),
        }
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(Self::Existing(bytes))
    }
}

impl<'a> PathNode<'a> for QueueKey<'a> {
    const NAME: &'static [u8] = b"queue";
}

#[derive(Clone, Copy)]
struct JobIdKey(JobId);
#[derive(Debug, thiserror::Error)]
#[error("Error parsing job id key")]
struct JobIdKeyError;

impl<'a> PathItem<'a> for JobIdKey {
    type Error = JobIdKeyError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        bytes
            .as_ref()
            .try_into()
            .map(JobId::from_bytes)
            .map(JobIdKey)
            .map_err(|_| JobIdKeyError)
    }
}

impl<'a> PathNode<'a> for JobIdKey {
    const NAME: &'static [u8] = b"job-id";
}

enum UniqueJobKey {
    New(&'static str),
    Existing(Vec<u8>),
}

impl<'a> PathItem<'a> for UniqueJobKey {
    type Error = std::convert::Infallible;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::New(new) => std::borrow::Cow::Borrowed(new.as_bytes()),
            Self::Existing(existing) => std::borrow::Cow::Borrowed(existing),
        }
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(Self::Existing(bytes.into_owned()))
    }
}
impl<'a> PathNode<'a> for UniqueJobKey {
    const NAME: &'static [u8] = b"unique-job";
}

struct QueueMapping;
impl Mapping for QueueMapping {
    type Key = UniqueJobKey;
    type Value = QueueJobKey;

    fn value_path(&self, value: Self::Value) -> Vec<u8> {
        let QueueJobKey(queue_name, job_id) = value;

        PathGen
            .push(QueueKey::Existing(queue_name))
            .push(JobIdKey(job_id))
            .prefix::<UniqueJobKey>()
            .to_bytes()
    }

    fn value_from_path(value_path: &[u8]) -> Option<Self::Value> {
        let parser = PathGen::parser()
            .push::<QueueKey>()
            .push::<JobIdKey>()
            .prefix::<UniqueJobKey>();

        let path = parser
            .parse::<Box<dyn std::error::Error>>(value_path)
            .ok()?;

        let (root, JobIdKey(job_id)) = path.pop().split();
        let (_root, queue_key) = root.split();

        match queue_key {
            QueueKey::New(queue_name) => Some(QueueJobKey(
                std::borrow::Cow::Borrowed(queue_name.as_bytes()),
                job_id,
            )),
            QueueKey::Existing(queue_name) => Some(QueueJobKey(
                std::borrow::Cow::Owned(queue_name.into_owned()),
                job_id,
            )),
        }
    }
}

#[async_trait::async_trait(?Send)]
impl QueueRepo for FjallRepo {
    async fn queue_length(&self) -> Result<u64, RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let jobs_prefix = PathGen.prefix::<QueueKey<'static>>().to_bytes();

            let length = tx.prefix(&inner.partition, jobs_prefix).count();

            Ok(length as _)
        })
        .await
    }

    #[tracing::instrument(skip(self))]
    async fn push(
        &self,
        queue_name: &'static str,
        job: serde_json::Value,
        unique_key: Option<&'static str>,
    ) -> Result<Option<JobId>, RepoError> {
        let metrics_guard = PushMetricsGuard::guard(queue_name);

        let job_id = self
            .op(move |inner| {
                let mapping = QueueMapping.bidirectional(&inner.partition);

                let id = JobId::gen();
                let job = serde_json::to_vec(&job).map_err(FjallError::Job)?;

                let mut tx = inner.db.write_tx();

                if let Some(unique_key) = unique_key {
                    match mapping.insert_unique(
                        &mut tx,
                        UniqueJobKey::New(unique_key),
                        QueueJobKey(std::borrow::Cow::Borrowed(queue_name.as_bytes()), id),
                    )? {
                        Ok(()) => {}
                        Err(MappingAlreadyExists) => return Ok(None),
                    }
                }

                let key_root = PathGen.push(QueueKey::New(queue_name)).push(JobIdKey(id));

                let job_key = key_root.clone().field(JobField).to_bytes();
                let state_key = key_root.field(StateField).to_bytes();

                tx.insert(&inner.partition, job_key, job);
                tx.insert(&inner.partition, state_key, JobState::pending().as_bytes());

                tx.commit()?;

                inner.job_notifications.notify(queue_name);

                Ok(Some(id))
            })
            .await?;

        metrics_guard.disarm();

        Ok(job_id)
    }

    #[tracing::instrument(skip_all, fields(job_id))]
    async fn pop(
        &self,
        queue_name: &'static str,
        worker_id: Uuid,
    ) -> Result<(JobId, serde_json::Value), RepoError> {
        let metrics_guard = PopMetricsGuard::guard(queue_name);

        loop {
            tracing::trace!("pop: looping");

            let mut interest = self
                .inner
                .job_notifications
                .register_interest(Arc::from(queue_name));

            let opt = self
                .op(move |inner| {
                    let now = time::OffsetDateTime::now_utc();

                    let read_tx = inner.db.read_tx();

                    let queue_prefix = PathGen
                        .push(QueueKey::New(queue_name))
                        .prefix::<JobIdKey>()
                        .to_bytes();

                    let state_key_parser = PathGen::parser()
                        .push::<QueueKey>()
                        .push::<JobIdKey>()
                        .field::<StateField>();

                    for res in read_tx.prefix(&inner.partition, queue_prefix) {
                        let (job_state_key, previous_state) = res?;

                        let state_key = match state_key_parser
                            .parse::<Box<dyn std::error::Error>>(&job_state_key)
                        {
                            Ok(state_key) => state_key,
                            Err(_) => continue,
                        };

                        if !JobState::from_bytes(&previous_state).is_some_and(|state| {
                            state.is_pending()
                                || state.is_older_than(time::Duration::seconds(30), now)
                        }) {
                            continue;
                        }

                        let new_state = JobState::running(worker_id);
                        let new_state_bytes = Slice::from(new_state.as_bytes());

                        let mut tx = inner.db.write_tx();

                        let updated_state =
                            tx.update_fetch(&inner.partition, job_state_key.clone(), |state| {
                                if state == Some(&previous_state) {
                                    Some(new_state_bytes.clone())
                                } else {
                                    state.cloned()
                                }
                            })?;

                        tx.commit()?;

                        let (key_root, StateField) = state_key.split();
                        let job_key = key_root.clone().field(JobField).to_bytes();
                        let (_, JobIdKey(job_id)) = key_root.split();

                        if updated_state.is_some_and(|s| s == new_state_bytes) {
                            let job_value: Option<serde_json::Value> = read_tx
                                .get(&inner.partition, job_key)?
                                .map(|slice| serde_json::from_slice(&slice[..]))
                                .transpose()
                                .map_err(FjallError::Job)?;

                            return Ok(job_value.map(|value| (job_id, value)));
                        }

                        tracing::debug!("contested");
                    }

                    Ok(None)
                })
                .await?;

            if let Some((job_id, job_json)) = opt {
                tracing::Span::current().record("job_id", format!("{}", job_id.0));

                metrics_guard.disarm();
                tracing::debug!("{job_json}");
                return Ok((job_id, job_json));
            }

            match interest
                .notified_timeout(Duration::from_secs(30))
                .with_poll_timer("fjall-pop-notify")
                .await
            {
                Ok(()) => tracing::debug!("Notified"),
                Err(_) => tracing::trace!("Timed out"),
            }
        }
    }

    #[tracing::instrument(skip(self, worker_id))]
    async fn heartbeat(
        &self,
        queue_name: &'static str,
        worker_id: Uuid,
        job_id: JobId,
    ) -> Result<(), RepoError> {
        self.op(move |inner| {
            let state_key = PathGen
                .push(QueueKey::New(queue_name))
                .push(JobIdKey(job_id))
                .field(StateField)
                .to_bytes();

            let mut tx = inner.db.write_tx();

            tx.update_fetch(&inner.partition, state_key, move |old_value| {
                let new_state = JobState::running(worker_id);

                if old_value.is_some() {
                    Some(Slice::from(new_state.as_bytes()))
                } else {
                    None
                }
            })?;

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(skip(self, _worker_id))]
    async fn complete_job(
        &self,
        queue_name: &'static str,
        _worker_id: Uuid,
        job_id: JobId,
        job_status: JobResult,
    ) -> Result<(), RepoError> {
        let retried = self
            .op(move |inner| {
                let mapping = QueueMapping.bidirectional(&inner.partition);
                let retry = matches!(job_status, JobResult::Failure);

                let mut tx = inner.db.write_tx();

                let key_root = PathGen
                    .push(QueueKey::New(queue_name))
                    .push(JobIdKey(job_id));
                let state_key = key_root.clone().field(StateField).to_bytes();
                let job_key = key_root.clone().field(JobField).to_bytes();
                let retries_key = key_root.field(RetriesField).to_bytes();

                let retry_count = tx
                    .get(&inner.partition, &retries_key)?
                    .and_then(|slice| slice[..8].try_into().ok())
                    .map(u64::from_be_bytes)
                    .unwrap_or(5_u64)
                    .saturating_sub(1);

                if retry_count > 0 && retry {
                    tx.insert(&inner.partition, retries_key, retry_count.to_be_bytes());
                    tx.commit()?;

                    Ok(true)
                } else {
                    tx.remove(&inner.partition, job_key);
                    tx.remove(&inner.partition, state_key);
                    tx.remove(&inner.partition, retries_key);
                    mapping.remove_by_value(
                        &mut tx,
                        QueueJobKey(std::borrow::Cow::Borrowed(queue_name.as_bytes()), job_id),
                    )?;

                    tx.commit()?;

                    Ok(false)
                }
            })
            .await?;

        match job_status {
            JobResult::Success => tracing::debug!("completed {job_id:?}"),
            JobResult::Failure if retried => {
                tracing::info!("{job_id:?} failed, marked for retry")
            }
            JobResult::Failure => tracing::warn!("{job_id:?} failed permantently"),
            JobResult::Aborted => tracing::warn!("{job_id:?} dead"),
        }

        Ok(())
    }
}

#[derive(Clone)]
enum SettingsKey<'a> {
    New(&'static str),
    Existing(std::borrow::Cow<'a, [u8]>),
}
impl<'a> PathItem<'a> for SettingsKey<'a> {
    type Error = std::convert::Infallible;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::New(queue_name) => std::borrow::Cow::Borrowed(queue_name.as_bytes()),
            Self::Existing(existing) => std::borrow::Cow::Borrowed(existing),
        }
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(Self::Existing(bytes))
    }
}
impl<'a> PathNode<'a> for SettingsKey<'a> {
    const NAME: &'static [u8] = b"setting";
}

#[async_trait::async_trait(?Send)]
impl SettingsRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self, value))]
    async fn set(&self, key: &'static str, value: Arc<[u8]>) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            let settings_key = PathGen.push(SettingsKey::New(key)).to_bytes();

            tx.insert(&inner.partition, settings_key, value);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn get(&self, key: &'static str) -> Result<Option<Arc<[u8]>>, RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let settings_key = PathGen.push(SettingsKey::New(key)).to_bytes();

            let opt = tx.get(&inner.partition, settings_key)?;

            Ok(opt.map(|slice| Arc::from(slice.to_vec())))
        })
        .await
    }
}

#[async_trait::async_trait(?Send)]
impl DetailsRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self))]
    async fn relate_details(
        &self,
        identifier: &Arc<str>,
        details: &Details,
    ) -> Result<(), RepoError> {
        let key = identifier.clone();
        let details = serde_json::to_vec(&details.inner)
            .map_err(FjallError::Details)
            .map_err(RepoError::FjallError)?;

        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            tx.insert(&inner.details, key, details);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn details(&self, identifier: &Arc<str>) -> Result<Option<Details>, RepoError> {
        let key = identifier.clone();

        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let opt = tx.get(&inner.details, key.as_bytes())?;

            opt.map(|slice| serde_json::from_slice(&slice).map(|inner| Details { inner }))
                .transpose()
                .map_err(FjallError::Details)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn cleanup_details(&self, identifier: &Arc<str>) -> Result<(), RepoError> {
        let key = identifier.clone();

        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            tx.remove(&inner.details, key);

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

#[async_trait::async_trait(?Send)]
impl StoreMigrationRepo for FjallRepo {
    async fn is_continuing_migration(&self) -> Result<bool, RepoError> {
        self.op(|inner| {
            let tx = inner.db.read_tx();

            let empty = tx.is_empty(&inner.migrated_identifiers)?;

            Ok(!empty)
        })
        .await
    }

    async fn mark_migrated(
        &self,
        old_identifier: &Arc<str>,
        new_identifier: &Arc<str>,
    ) -> Result<(), RepoError> {
        let key = new_identifier.clone();
        let value = old_identifier.clone();

        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            tx.insert(&inner.migrated_identifiers, key, value);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    async fn is_migrated(&self, identifier: &Arc<str>) -> Result<bool, RepoError> {
        let key = identifier.clone();

        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let contains = tx.contains_key(&inner.migrated_identifiers, key.as_bytes())?;

            Ok(contains)
        })
        .await
    }

    async fn clear(&self) -> Result<(), RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let mut maybe_write_tx = None;
            let mut count = 0;

            for res in tx.keys(&inner.migrated_identifiers) {
                let key = res?;

                let write_tx = maybe_write_tx.get_or_insert_with(move || inner.db.write_tx());

                write_tx.remove(&inner.migrated_identifiers, key);

                count += 1;

                if count == 1000 {
                    count = 0;
                    if let Some(write_tx) = maybe_write_tx.take() {
                        write_tx.commit()?;
                    }
                }
            }

            Ok(())
        })
        .await
    }
}

struct Identifier(Arc<str>);
#[derive(Debug, thiserror::Error)]
#[error("Error parsing identifier")]
struct IdentifierError;
impl<'a> PathItem<'a> for Identifier {
    type Error = IdentifierError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let s = std::str::from_utf8(&bytes).map_err(|_| IdentifierError)?;

        Ok(Identifier(Arc::from(String::from(s))))
    }
}
impl<'a> PathNode<'a> for Identifier {
    const NAME: &'static [u8] = b"identifier";
}

struct MotionIdentifier(Arc<str>);
impl<'a> PathItem<'a> for MotionIdentifier {
    type Error = IdentifierError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let s = std::str::from_utf8(&bytes).map_err(|_| IdentifierError)?;

        Ok(MotionIdentifier(Arc::from(String::from(s))))
    }
}
impl<'a> PathNode<'a> for MotionIdentifier {
    const NAME: &'static [u8] = b"motion-identifier";
}

struct Blurhash(Arc<str>);
#[derive(Debug, thiserror::Error)]
#[error("Error parsing blurhash")]
struct BlurhashError;
impl<'a> PathItem<'a> for Blurhash {
    type Error = BlurhashError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let s = std::str::from_utf8(&bytes).map_err(|_| BlurhashError)?;

        Ok(Blurhash(Arc::from(String::from(s))))
    }
}
impl<'a> PathNode<'a> for Blurhash {
    const NAME: &'static [u8] = b"blurhash";
}

struct HashIdentifierMapping;
impl tree::Mapping for HashIdentifierMapping {
    type Key = Hash;
    type Value = Identifier;
}

struct HashMotionIdentifierMapping;
impl tree::Mapping for HashMotionIdentifierMapping {
    type Key = Hash;
    type Value = MotionIdentifier;
}

struct HashBlurhashMapping;
impl tree::Mapping for HashBlurhashMapping {
    type Key = Hash;
    type Value = Blurhash;
}

struct HashVariantIdentifierMapping;
impl tree::Mapping for HashVariantIdentifierMapping {
    type Key = HashVariant;
    type Value = Identifier;

    fn key_path(&self, HashVariant(hash, variant): Self::Key) -> Vec<u8> {
        PathGen
            .push(hash)
            .push(Variant(variant))
            .prefix::<Identifier>()
            .to_bytes()
    }

    fn key_prefix(&self, HashVariant(hash, _): Self::Key) -> Vec<u8> {
        PathGen.push(hash).prefix::<Variant>().to_bytes()
    }

    fn parse_key_path(key_path_bytes: &[u8]) -> Option<Self::Key> {
        let parser = PathGen::parser()
            .push::<Hash>()
            .push::<Variant>()
            .prefix::<Identifier>();

        let key_path = parser
            .parse::<Box<dyn std::error::Error>>(key_path_bytes)
            .ok()?;

        let (root, Variant(variant)) = key_path.pop().split();
        let (_root, hash) = root.split();

        Some(HashVariant(hash, variant))
    }
}

#[async_trait::async_trait(?Send)]
impl HashRepo for FjallRepo {
    async fn size(&self) -> Result<u64, RepoError> {
        self.op(|inner| {
            let created_mapping = HashCreatedMapping.bidirectional(&inner.partition);

            let tx = inner.db.read_tx();

            let len = created_mapping.len(&tx)?;

            Ok(len as _)
        })
        .await
    }

    async fn bound(&self, hash: Hash) -> Result<Option<OrderedHash>, RepoError> {
        self.op(move |inner| {
            let created_mapping = HashCreatedMapping.bidirectional(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = created_mapping
                .get(&tx, hash.clone())?
                .map(|Created(Timestamp(timestamp, ..))| OrderedHash { hash, timestamp });

            Ok(opt)
        })
        .await
    }

    async fn hashes_ordered(
        &self,
        bound: Option<OrderedHash>,
        limit: usize,
    ) -> Result<HashPage, RepoError> {
        use std::ops::Bound;

        let (page_range, prev_range) = match &bound {
            Some(ordered_hash) => {
                let timestamp = Timestamp(ordered_hash.timestamp, ordered_hash.hash.to_bytes());
                (
                    (
                        Bound::Unbounded,
                        Bound::Included(Created(timestamp.clone())),
                    ),
                    Some((Bound::Included(Created(timestamp)), Bound::Unbounded)),
                )
            }
            None => ((Bound::Unbounded, Bound::Unbounded), None),
        };

        self.bounded_hashes(page_range, prev_range, limit).await
    }

    async fn hash_page_by_date(
        &self,
        date: time::OffsetDateTime,
        limit: usize,
    ) -> Result<HashPage, RepoError> {
        use std::ops::Bound;

        let timestamp = Timestamp(date, vec![]);

        let page_range = (
            Bound::Unbounded,
            Bound::Included(Created(timestamp.clone())),
        );
        let prev_range = Some((Bound::Included(Created(timestamp)), Bound::Unbounded));

        self.bounded_hashes(page_range, prev_range, limit).await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn create_hash_with_timestamp(
        &self,
        hash: Hash,
        identifier: &Arc<str>,
        timestamp: time::OffsetDateTime,
    ) -> Result<Result<(), HashAlreadyExists>, RepoError> {
        let created_key = Timestamp(timestamp, hash.to_bytes());
        let identifier = Identifier(Arc::clone(identifier));

        self.op(move |inner| {
            let created_mapping = HashCreatedMapping.bidirectional(&inner.partition);
            let identifier_mapping = HashIdentifierMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            if let Err(MappingAlreadyExists) =
                created_mapping.insert_unique(&mut tx, hash.clone(), Created(created_key))?
            {
                tx.rollback();
                return Ok(Err(HashAlreadyExists));
            }

            identifier_mapping.insert(&mut tx, hash, identifier);

            tx.commit()?;

            Ok(Ok(()))
        })
        .await
    }

    async fn update_identifier(&self, hash: Hash, identifier: &Arc<str>) -> Result<(), RepoError> {
        let identifier = Identifier(Arc::clone(identifier));

        self.op(move |inner| {
            let identifier_mapping = HashIdentifierMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            identifier_mapping.insert(&mut tx, hash, identifier);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn identifier(&self, hash: Hash) -> Result<Option<Arc<str>>, RepoError> {
        self.op(move |inner| {
            let identifier_mapping = HashIdentifierMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = identifier_mapping.get(&tx, hash)?;

            Ok(opt.map(|Identifier(id)| id))
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn relate_blurhash(&self, hash: Hash, blurhash: Arc<str>) -> Result<(), RepoError> {
        self.op(move |inner| {
            let blurhash_mapping = HashBlurhashMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            blurhash_mapping.insert(&mut tx, hash, Blurhash(blurhash));

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn blurhash(&self, hash: Hash) -> Result<Option<Arc<str>>, RepoError> {
        self.op(move |inner| {
            let blurhash_mapping = HashBlurhashMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = blurhash_mapping.get(&tx, hash)?;

            Ok(opt.map(|Blurhash(bh)| bh))
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn relate_motion_identifier(
        &self,
        hash: Hash,
        identifier: &Arc<str>,
    ) -> Result<(), RepoError> {
        let motion_identifier = MotionIdentifier(Arc::clone(identifier));

        self.op(move |inner| {
            let motion_identifier_mapping = HashMotionIdentifierMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            motion_identifier_mapping.insert(&mut tx, hash, motion_identifier);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn motion_identifier(&self, hash: Hash) -> Result<Option<Arc<str>>, RepoError> {
        self.op(move |inner| {
            let motion_identifier_mapping = HashMotionIdentifierMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = motion_identifier_mapping.get(&tx, hash)?;

            Ok(opt.map(|MotionIdentifier(mi)| mi))
        })
        .await
    }

    #[tracing::instrument(skip(self))]
    async fn cleanup_hash(&self, hash: Hash) -> Result<(), RepoError> {
        self.op(move |inner| {
            let created_mapping = HashCreatedMapping.bidirectional(&inner.partition);
            let identifier_mapping = HashIdentifierMapping.tree(&inner.partition);
            let blurhash_mapping = HashBlurhashMapping.tree(&inner.partition);
            let motion_identifier_mapping = HashMotionIdentifierMapping.tree(&inner.partition);
            let variant_identifier_mapping = HashVariantIdentifierMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            let variant_keys = variant_identifier_mapping
                .prefix(&mut tx, HashVariant(hash.clone(), String::new()))
                .filter_map(Result::ok)
                .map(|(k, _)| k)
                .collect::<Vec<_>>();

            created_mapping.remove(&mut tx, hash.clone())?;
            identifier_mapping.remove(&mut tx, hash.clone());
            blurhash_mapping.remove(&mut tx, hash.clone());
            motion_identifier_mapping.remove(&mut tx, hash);

            for key in variant_keys {
                variant_identifier_mapping.remove(&mut tx, key);
            }

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

fn variant_notification_key(hash: &Hash, variant: &str) -> Arc<str> {
    Arc::from(format!("{}{variant}", hash.to_base64()))
}

#[async_trait::async_trait(?Send)]
impl VariantRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self))]
    async fn claim_variant_processing_rights(
        &self,
        hash: Hash,
        variant: String,
    ) -> Result<Result<(), NotificationEntry>, RepoError> {
        let key = (hash.clone(), variant.clone());
        let now = time::OffsetDateTime::now_utc();
        let entry = self
            .inner
            .variant_notifications
            .register_interest(variant_notification_key(&hash, &variant));

        match self.inner.variant_process_map.entry(key.clone()) {
            dashmap::mapref::entry::Entry::Occupied(mut occupied_entry) => {
                if occupied_entry
                    .get()
                    .saturating_add(time::Duration::minutes(2))
                    > now
                {
                    return Ok(Err(entry));
                }

                occupied_entry.insert(now);
            }
            dashmap::mapref::entry::Entry::Vacant(vacant_entry) => {
                vacant_entry.insert(now);
            }
        }

        if self.variant_identifier(hash, variant).await?.is_some() {
            self.inner.variant_process_map.remove(&key);
            return Ok(Err(entry));
        }

        Ok(Ok(()))
    }

    async fn variant_waiter(
        &self,
        hash: Hash,
        variant: String,
    ) -> Result<NotificationEntry, RepoError> {
        let entry = self
            .inner
            .variant_notifications
            .register_interest(variant_notification_key(&hash, &variant));

        Ok(entry)
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn variant_heartbeat(&self, hash: Hash, variant: String) -> Result<(), RepoError> {
        let key = (hash, variant);
        let now = time::OffsetDateTime::now_utc();

        if let dashmap::mapref::entry::Entry::Occupied(mut occupied_entry) =
            self.inner.variant_process_map.entry(key)
        {
            occupied_entry.insert(now);
        }

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn notify_variant(&self, hash: Hash, variant: String) -> Result<(), RepoError> {
        let key = (hash.clone(), variant.clone());
        self.inner.variant_process_map.remove(&key);

        let key = variant_notification_key(&hash, &variant);
        self.inner.variant_notifications.notify(&key);

        Ok(())
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn relate_variant_identifier(
        &self,
        hash: Hash,
        variant: String,
        identifier: &Arc<str>,
    ) -> Result<Result<(), VariantAlreadyExists>, RepoError> {
        let key = HashVariant(hash, variant);
        let value = Identifier(Arc::clone(identifier));

        self.op(move |inner| {
            let variant_identifier_mapping = HashVariantIdentifierMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            if variant_identifier_mapping.contains_key(&mut tx, key.clone())? {
                tx.rollback();
                return Ok(Err(VariantAlreadyExists));
            }

            variant_identifier_mapping.insert(&mut tx, key, value);

            tx.commit()?;

            Ok(Ok(()))
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn variant_identifier(
        &self,
        hash: Hash,
        variant: String,
    ) -> Result<Option<Arc<str>>, RepoError> {
        self.op(move |inner| {
            let mapping = HashVariantIdentifierMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = mapping.get(&tx, HashVariant(hash, variant))?;

            Ok(opt.map(|Identifier(id)| id))
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn variants(&self, hash: Hash) -> Result<Vec<(String, Arc<str>)>, RepoError> {
        self.op(move |inner| {
            let mapping = HashVariantIdentifierMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let v = mapping
                .read_prefix(&tx, HashVariant(hash, String::new()))
                .filter_map(Result::ok)
                .map(|(HashVariant(_, variant), Identifier(identifier))| (variant, identifier))
                .collect::<Vec<_>>();

            Ok(v)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn remove_variant(&self, hash: Hash, variant: String) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mapping = HashVariantIdentifierMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            mapping.remove(&mut tx, HashVariant(hash, variant));

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

struct HashAlias(Hash, Alias);
#[derive(Debug, thiserror::Error)]
#[error("Error parsing HashAlias")]
struct HashAliasError;

impl<'a> PathItem<'a> for HashAlias {
    type Error = HashAliasError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        let hash_bytes = self.0.to_bytes();
        let alias_bytes = self.1.to_bytes();

        let hash_len = hash_bytes.len() as u64;

        let mut bytes = hash_len.to_be_bytes().to_vec();
        bytes.extend(hash_bytes);
        bytes.extend(alias_bytes);

        std::borrow::Cow::Owned(bytes)
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let len_bytes = bytes[0..8].try_into().map_err(|_| HashAliasError)?;
        let len = u64::from_be_bytes(len_bytes) as usize;

        let bytes = &bytes[8..];

        let hash = Hash::from_bytes(&bytes[..len]).ok_or(HashAliasError)?;

        let alias = Alias::from_slice(&bytes[len..]).ok_or(HashAliasError)?;

        Ok(Self(hash, alias))
    }
}
impl<'a> PathNode<'a> for HashAlias {
    const NAME: &'static [u8] = b"hash-alias";
}

struct Empty;
#[derive(Debug, thiserror::Error)]
#[error("Nonempty buffer")]
struct EmptyError;

impl<'a> PathItem<'a> for Empty {
    type Error = EmptyError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(&[])
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if bytes.is_empty() {
            Ok(Empty)
        } else {
            Err(EmptyError)
        }
    }
}
impl<'a> PathNode<'a> for Empty {
    const NAME: &'static [u8] = b"empty";
}

struct AliasHashMapping;
impl tree::Mapping for AliasHashMapping {
    type Key = Alias;
    type Value = Hash;
}

struct HashAliasMapping;
impl tree::Mapping for HashAliasMapping {
    type Key = HashAlias;
    type Value = Empty;

    fn key_path(&self, HashAlias(hash, alias): Self::Key) -> Vec<u8> {
        PathGen.push(hash).push(alias).prefix::<Empty>().to_bytes()
    }

    fn key_prefix(&self, HashAlias(hash, _alias): Self::Key) -> Vec<u8> {
        PathGen.push(hash).prefix::<Alias>().to_bytes()
    }

    fn parse_key_path(key_path_bytes: &[u8]) -> Option<Self::Key> {
        let parser = PathGen::parser()
            .push::<Hash>()
            .push::<Alias>()
            .prefix::<Empty>();

        let key_path = parser
            .parse::<Box<dyn std::error::Error>>(key_path_bytes)
            .ok()?;

        let (root, alias) = key_path.pop().split();

        let (_root, hash) = root.split();

        Some(HashAlias(hash, alias))
    }
}

struct AliasDeleteTokenMapping;
impl tree::Mapping for AliasDeleteTokenMapping {
    type Key = Alias;
    type Value = DeleteToken;
}

#[async_trait::async_trait(?Send)]
impl AliasRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self))]
    async fn create_alias(
        &self,
        alias: &Alias,
        delete_token: &DeleteToken,
        hash: Hash,
    ) -> Result<Result<(), AliasAlreadyExists>, RepoError> {
        let alias = alias.clone();
        let delete_token = delete_token.clone();

        self.op(move |inner| {
            let delete_token_mapping = AliasDeleteTokenMapping.tree(&inner.partition);
            let alias_hash_mapping = AliasHashMapping.tree(&inner.partition);
            let hash_alias_mapping = HashAliasMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            if alias_hash_mapping.contains_key(&mut tx, alias.clone())? {
                tx.rollback();
                return Ok(Err(AliasAlreadyExists));
            }

            alias_hash_mapping.insert(&mut tx, alias.clone(), hash.clone());
            hash_alias_mapping.insert(&mut tx, HashAlias(hash, alias.clone()), Empty);
            delete_token_mapping.insert(&mut tx, alias, delete_token);

            tx.commit()?;

            Ok(Ok(()))
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn delete_token(&self, alias: &Alias) -> Result<Option<DeleteToken>, RepoError> {
        let alias = alias.clone();

        self.op(move |inner| {
            let delete_token_mapping = AliasDeleteTokenMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = delete_token_mapping.get(&tx, alias)?;

            Ok(opt)
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn hash(&self, alias: &Alias) -> Result<Option<Hash>, RepoError> {
        let alias = alias.clone();

        self.op(move |inner| {
            let mapping = AliasHashMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let opt = mapping.get(&tx, alias)?;

            Ok(opt)
        })
        .await
    }

    #[tracing::instrument(skip_all)]
    async fn aliases_for_hash(&self, hash: Hash) -> Result<Vec<Alias>, RepoError> {
        self.op(move |inner| {
            let hash_alias_mapping = HashAliasMapping.tree(&inner.partition);

            let tx = inner.db.read_tx();

            let v = hash_alias_mapping
                .read_prefix(&tx, HashAlias(hash, Alias::generate(".whatevs".into())))
                .filter_map(Result::ok)
                .map(|(HashAlias(_hash, alias), Empty)| alias)
                .collect();

            Ok(v)
        })
        .await
    }

    #[tracing::instrument(skip(self))]
    async fn cleanup_alias(&self, alias: &Alias) -> Result<(), RepoError> {
        let alias = alias.clone();

        self.op(move |inner| {
            let hash_alias_mapping = HashAliasMapping.tree(&inner.partition);
            let alias_hash_mapping = AliasHashMapping.tree(&inner.partition);
            let delete_token_mapping = AliasDeleteTokenMapping.tree(&inner.partition);

            let mut tx = inner.db.write_tx();

            if let Some(hash) = alias_hash_mapping.write_get(&mut tx, alias.clone())? {
                alias_hash_mapping.remove(&mut tx, alias.clone());
                hash_alias_mapping.remove(&mut tx, HashAlias(hash, alias.clone()));
            }

            delete_token_mapping.remove(&mut tx, alias);

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

impl std::fmt::Debug for FjallRepo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FjallRepo").finish()
    }
}
