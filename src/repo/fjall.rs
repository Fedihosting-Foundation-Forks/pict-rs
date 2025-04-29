use crate::{
    error_code::OwnedErrorCode, future::WithPollTimer, serde_str::Serde,
    stream::from_unsend_iterator,
};
use fjall::{
    Config, ReadTransaction, Slice, TransactionalKeyspace, TransactionalPartitionHandle,
    WriteTransaction,
};
use futures_core::stream::LocalBoxStream;
use std::{path::PathBuf, sync::Arc, time::Duration};
use url::Url;
use uuid::Uuid;

use super::{
    metrics::{PopMetricsGuard, PushMetricsGuard, WaitMetricsGuard},
    notification_map::NotificationMap,
    Alias, AliasAccessRepo, BaseRepo, DeleteToken, Details, DetailsRepo, Hash, JobId, JobResult,
    ProxyAlreadyExists, ProxyRepo, QueueRepo, RepoError, SettingsRepo, UploadId, UploadRepo,
    UploadResult, VariantAccessRepo,
};

pub(crate) struct FjallRepo {
    inner: Arc<FjallInner>,
}

#[derive(Clone)]
struct FjallInner {
    proxies: BidirectionalMapping,
    alias_accesses: BidirectionalMapping,
    variant_accesses: BidirectionalMapping,
    uploads: TransactionalPartitionHandle,
    upload_notifications: NotificationMap,
    jobs: TransactionalPartitionHandle,
    job_state: TransactionalPartitionHandle,
    job_retries: TransactionalPartitionHandle,
    unique_jobs: BidirectionalMapping,
    job_notifications: NotificationMap,
    settings: TransactionalPartitionHandle,
    details: TransactionalPartitionHandle,
    db: TransactionalKeyspace,
}

#[derive(Clone)]
struct BidirectionalMapping {
    forward: TransactionalPartitionHandle,
    inverse: TransactionalPartitionHandle,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum FjallError {
    #[error("Error in fjall")]
    Fjall(#[from] fjall::Error),

    #[error("Error parsing variant key")]
    VariantKey(#[from] VariantKeyError),

    #[error("Error encoding or decoding upload result")]
    UploadResult(#[source] serde_json::Error),

    #[error("Error encoding or decoding job data")]
    Job(#[source] serde_json::Error),

    #[error("Error encoding or decoding details data")]
    Details(#[source] serde_json::Error),
}

#[derive(Debug)]
struct MappingAlreadyExists;

impl BidirectionalMapping {
    fn open(db: &TransactionalKeyspace, name: &str) -> Result<Self, fjall::Error> {
        let forward_name = format!("{name}-forward");
        let inverse_name = format!("{name}-inverse");

        let forward = db.open_partition(&forward_name, Default::default())?;
        let inverse = db.open_partition(&inverse_name, Default::default())?;

        Ok(Self { forward, inverse })
    }

    fn insert_unique<K, V>(
        &self,
        transaction: &mut WriteTransaction,
        key: K,
        value: V,
    ) -> Result<Result<(), MappingAlreadyExists>, fjall::Error>
    where
        K: Into<Slice>,
        V: Into<Slice>,
    {
        let key = key.into();
        let value = value.into();

        let prev = transaction.fetch_update(&self.forward, key.clone(), |old_value| {
            if old_value.is_some() {
                old_value.cloned()
            } else {
                Some(value.clone())
            }
        })?;

        if prev.is_some() {
            Ok(Err(MappingAlreadyExists))
        } else {
            transaction.insert(&self.inverse, value, key);

            Ok(Ok(()))
        }
    }

    fn overwrite<K, V>(
        &self,
        transaction: &mut WriteTransaction,
        key: K,
        value: V,
    ) -> Result<(), fjall::Error>
    where
        K: Into<Slice>,
        V: Into<Slice>,
    {
        let key = key.into();
        let value = value.into();

        let prev = transaction.get(&self.forward, key.clone())?;

        transaction.insert(&self.forward, key.clone(), value.clone());

        if let Some(old_value) = prev {
            transaction.remove(&self.inverse, old_value);
        }

        transaction.insert(&self.inverse, value, key);

        Ok(())
    }

    fn get_value<K>(
        &self,
        transaction: &ReadTransaction,
        key: K,
    ) -> Result<Option<Slice>, fjall::Error>
    where
        K: AsRef<[u8]>,
    {
        transaction.get(&self.forward, key)
    }

    fn remove_by_value<V>(
        &self,
        transaction: &mut WriteTransaction,
        value: V,
    ) -> Result<(), fjall::Error>
    where
        V: Into<Slice>,
    {
        let value = value.into();

        if let Some(key) = transaction.get(&self.inverse, value.clone())? {
            transaction.remove(&self.inverse, value);
            transaction.remove(&self.forward, key);
        }

        Ok(())
    }

    fn remove_by_key<K>(
        &self,
        transaction: &mut WriteTransaction,
        key: K,
    ) -> Result<(), fjall::Error>
    where
        K: Into<Slice>,
    {
        let key = key.into();

        if let Some(value) = transaction.get(&self.forward, key.clone())? {
            transaction.remove(&self.forward, key);
            transaction.remove(&self.inverse, value);
        }

        Ok(())
    }
}

fn transform_error(_e: FjallError) -> RepoError {
    todo!()
}

impl FjallRepo {
    #[tracing::instrument]
    pub(crate) fn build(mut path: PathBuf, cache_capacity: u64) -> color_eyre::Result<Self> {
        path.push("v0.5.0");

        let db = Config::new(path)
            .cache_size(cache_capacity)
            .open_transactional()?;

        if db.partition_count() == 0 {
            tracing::info!("No existing Fjall database found, creating an empty Fjall repo");
        }

        Ok(Self {
            inner: Arc::new(FjallInner {
                proxies: BidirectionalMapping::open(&db, "proxies")?,
                alias_accesses: BidirectionalMapping::open(&db, "alias-accesses")?,
                variant_accesses: BidirectionalMapping::open(&db, "variant-accesses")?,
                uploads: db.open_partition("uploads", Default::default())?,
                upload_notifications: NotificationMap::new(),
                jobs: db.open_partition("jobs", Default::default())?,
                job_state: db.open_partition("job-state", Default::default())?,
                job_retries: db.open_partition("job-retries", Default::default())?,
                unique_jobs: BidirectionalMapping::open(&db, "unique-jobs")?,
                job_notifications: NotificationMap::new(),
                settings: db.open_partition("settings", Default::default())?,
                details: db.open_partition("details", Default::default())?,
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
            .map_err(transform_error)
    }
}

impl BaseRepo for FjallRepo {}

#[async_trait::async_trait(?Send)]
impl ProxyRepo for FjallRepo {
    async fn relate_url(
        &self,
        url: Url,
        alias: Alias,
    ) -> Result<Result<(), ProxyAlreadyExists>, RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            match inner
                .proxies
                .insert_unique(&mut tx, url.as_str().as_bytes(), alias.to_bytes())?
            {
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

            let alias = inner.proxies.get_value(&tx, url.as_str().as_bytes())?;

            Ok(alias.and_then(|a| Alias::from_slice(&a)))
        })
        .await
    }

    async fn remove_relation(&self, alias: Alias) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            inner.proxies.remove_by_value(&mut tx, alias.to_bytes())?;

            Ok(())
        })
        .await
    }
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
            let mut value_bytes = accessed.unix_timestamp_nanos().to_be_bytes().to_vec();
            value_bytes.extend_from_slice(&alias.to_bytes());
            let value_bytes = Slice::from(value_bytes);

            let mut tx = inner.db.write_tx();

            inner
                .alias_accesses
                .overwrite(&mut tx, alias.to_bytes(), value_bytes)?;

            Ok(())
        })
        .await
    }

    async fn alias_accessed_at(
        &self,
        alias: Alias,
    ) -> Result<Option<time::OffsetDateTime>, RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let Some(timestamp) = inner.alias_accesses.get_value(&tx, alias.to_bytes())? else {
                return Ok(None);
            };

            let timestamp = timestamp[0..16].try_into().expect("valid timestamp bytes");

            let timestamp =
                time::OffsetDateTime::from_unix_timestamp_nanos(i128::from_be_bytes(timestamp))
                    .expect("valid timestamp");

            Ok(Some(timestamp))
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn older_aliases(
        &self,
        timestamp: time::OffsetDateTime,
    ) -> Result<LocalBoxStream<'static, Result<Alias, RepoError>>, RepoError> {
        let inner = Arc::clone(&self.inner);

        Ok(Box::pin(from_unsend_iterator(
            move || {
                let time_bytes = timestamp.unix_timestamp_nanos().to_be_bytes().to_vec();

                let tx = inner.db.read_tx();

                let iterator = tx
                    .range(&inner.alias_accesses.inverse, ..=time_bytes)
                    .filter_map(|res| {
                        res.map_err(FjallError::from)
                            .map_err(transform_error)
                            .map(|(_, value)| Alias::from_slice(&value))
                            .transpose()
                    });

                iterator
            },
            8,
        )))
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn remove_alias_access(&self, alias: Alias) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            inner
                .alias_accesses
                .remove_by_key(&mut tx, alias.to_bytes())?;

            tx.commit()?;

            Ok(())
        })
        .await
    }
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
            let hash = hash.to_bytes();
            let key = Slice::from(variant_access_key(&hash, &variant));

            let mut value_bytes = accessed.unix_timestamp_nanos().to_be_bytes().to_vec();
            value_bytes.extend_from_slice(&key);
            let value_bytes = Slice::from(value_bytes);

            let mut tx = inner.db.write_tx();

            inner
                .variant_accesses
                .overwrite(&mut tx, key, value_bytes)?;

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
            let hash = hash.to_bytes();
            let key = variant_access_key(&hash, &variant);

            let tx = inner.db.read_tx();

            let Some(timestamp) = inner.variant_accesses.get_value(&tx, key)? else {
                return Ok(None);
            };

            let timestamp = timestamp[0..16].try_into().expect("valid timestamp bytes");

            let timestamp =
                time::OffsetDateTime::from_unix_timestamp_nanos(i128::from_be_bytes(timestamp))
                    .expect("valid timestamp");

            Ok(Some(timestamp))
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn older_variants(
        &self,
        timestamp: time::OffsetDateTime,
    ) -> Result<LocalBoxStream<'static, Result<(Hash, String), RepoError>>, RepoError> {
        let inner = Arc::clone(&self.inner);

        Ok(Box::pin(from_unsend_iterator(
            move || {
                let time_bytes = timestamp.unix_timestamp_nanos().to_be_bytes().to_vec();

                let tx = inner.db.read_tx();

                tx.range(&inner.variant_accesses.inverse, ..=time_bytes)
                    .map(|res| {
                        let (_, bytes) = res.map_err(FjallError::from).map_err(transform_error)?;

                        parse_variant_access_key(bytes)
                            .map_err(FjallError::from)
                            .map_err(transform_error)
                    })
            },
            8,
        )))
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn remove_variant_access(&self, hash: Hash, variant: String) -> Result<(), RepoError> {
        self.op(move |inner| {
            let hash = hash.to_bytes();
            let key = Slice::from(variant_access_key(&hash, &variant));

            let mut tx = inner.db.write_tx();

            inner.variant_accesses.remove_by_key(&mut tx, key)?;

            tx.commit()?;

            Ok(())
        })
        .await
    }
}

fn variant_access_key(hash: &[u8], variant: &str) -> Vec<u8> {
    let variant = variant.as_bytes();

    let hash_len: u64 = u64::try_from(hash.len()).expect("Length is reasonable");

    let mut out = Vec::with_capacity(8 + hash.len() + variant.len());

    let hash_length_bytes: [u8; 8] = hash_len.to_be_bytes();
    out.extend(hash_length_bytes);
    out.extend(hash);
    out.extend(variant);
    out
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum VariantKeyError {
    #[error("Bytes too short to be VariantAccessKey")]
    TooShort,

    #[error("Prefix Length is longer than backing bytes")]
    InvalidLength,

    #[error("Invalid utf8 in Variant")]
    Utf8,

    #[error("Hash format is invalid")]
    InvalidHash,
}

fn parse_variant_access_key(bytes: Slice) -> Result<(Hash, String), VariantKeyError> {
    if bytes.len() < 8 {
        return Err(VariantKeyError::TooShort);
    }

    let hash_len = u64::from_be_bytes(bytes[..8].try_into().expect("Verified length"));
    let hash_len: usize = usize::try_from(hash_len).expect("Length is reasonable");

    if (hash_len + 8) > bytes.len() {
        return Err(VariantKeyError::InvalidLength);
    }

    let hash = Hash::from_bytes(&bytes[8..hash_len]).ok_or(VariantKeyError::InvalidHash)?;

    let variant_len = bytes.len().saturating_sub(8).saturating_sub(hash_len);

    if variant_len == 0 {
        return Ok((hash, String::new()));
    }

    let variant_start = 8 + hash_len;

    let variant = std::str::from_utf8(&bytes[variant_start..])
        .map_err(|_| VariantKeyError::Utf8)?
        .to_string();

    Ok((hash, variant))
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

#[async_trait::async_trait(?Send)]
impl UploadRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self))]
    async fn create_upload(&self) -> Result<UploadId, RepoError> {
        self.op(move |inner| {
            let upload_id = UploadId::generate();

            let mut tx = inner.db.write_tx();

            tx.insert(&inner.uploads, upload_id.as_bytes(), b"1");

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
                    let maybe_slice = tx.get(&inner.uploads, upload_id.as_bytes())?;

                    if let Some(slice) = maybe_slice {
                        let result = serde_json::from_slice::<InnerUploadResult>(&slice)
                            .map_err(FjallError::UploadResult)?;

                        Ok(Some(result))
                    } else {
                        Ok(None)
                    }
                })
                .await?;

            if let Some(result) = maybe_result {
                guard.disarm();
                return Ok(result.into());
            }

            match notified.await {
                Ok(()) => tracing::debug!("Notified"),
                Err(_) => tracing::trace!("Timed out"),
            }
        }
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn claim(&self, upload_id: UploadId) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            tx.remove(&inner.uploads, upload_id.as_bytes());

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
            let result: InnerUploadResult = result.into();
            let result = serde_json::to_vec(&result).map_err(FjallError::UploadResult)?;

            let mut tx = inner.db.write_tx();

            tx.insert(&inner.uploads, upload_id.as_bytes(), result);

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

fn job_key(queue: &'static str, job_id: JobId) -> Arc<[u8]> {
    let mut key = queue.as_bytes().to_vec();
    key.extend(job_id.as_bytes());

    Arc::from(key)
}

/*
fn try_into_arc_str(ivec: Slice) -> Result<Arc<str>, FjallError> {
    std::str::from_utf8(&ivec[..])
        .map_err(FjallError::Utf8)
        .map(String::from)
        .map(Arc::from)
}
*/

#[async_trait::async_trait(?Send)]
impl QueueRepo for FjallRepo {
    async fn queue_length(&self) -> Result<u64, RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let length = tx.len(&inner.jobs)?;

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
                let id = JobId::gen();
                let key = job_key(queue_name, id);
                let job = serde_json::to_vec(&job).map_err(FjallError::Job)?;

                let mut tx = inner.db.write_tx();

                if let Some(unique_key) = unique_key {
                    match inner
                        .unique_jobs
                        .insert_unique(&mut tx, unique_key, key.clone())?
                    {
                        Ok(()) => {}
                        Err(MappingAlreadyExists) => return Ok(None),
                    }
                }

                tx.insert(&inner.jobs, Arc::clone(&key), job);
                tx.insert(&inner.job_state, key, JobState::pending().as_bytes());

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

                    for res in read_tx.prefix(&inner.job_state, queue_name) {
                        let (job_key, previous_state) = res?;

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
                            tx.update_fetch(&inner.job_state, job_key.clone(), |state| {
                                if state == Some(&previous_state) {
                                    Some(new_state_bytes.clone())
                                } else {
                                    state.cloned()
                                }
                            })?;

                        tx.commit()?;

                        if updated_state.is_some_and(|s| s == new_state_bytes) {
                            let job_value: Option<serde_json::Value> = read_tx
                                .get(&inner.jobs, job_key.clone())?
                                .map(|slice| serde_json::from_slice(&slice[..]))
                                .transpose()
                                .map_err(FjallError::Job)?;

                            let id_bytes = &job_key[queue_name.len()..];

                            let id_bytes: [u8; 16] = id_bytes.try_into().expect("Key length");

                            let job_id = JobId::from_bytes(id_bytes);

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
            let key = job_key(queue_name, job_id);

            let mut tx = inner.db.write_tx();

            tx.update_fetch(&inner.job_state, key, move |old_value| {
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
                let retry = matches!(job_status, JobResult::Failure);

                let key = job_key(queue_name, job_id);

                let mut tx = inner.db.write_tx();

                let retry_count = tx
                    .get(&inner.job_retries, &key)?
                    .and_then(|slice| slice[0..8].try_into().ok())
                    .map(u64::from_be_bytes)
                    .unwrap_or(5_u64)
                    .saturating_sub(1);

                if retry_count > 0 && retry {
                    tx.insert(&inner.job_retries, &key[..], retry_count.to_be_bytes());
                    tx.commit()?;

                    Ok(true)
                } else {
                    tx.remove(&inner.jobs, &key[..]);
                    tx.remove(&inner.job_state, &key[..]);
                    tx.remove(&inner.job_retries, &key[..]);
                    inner.unique_jobs.remove_by_value(&mut tx, &key[..])?;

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

#[async_trait::async_trait(?Send)]
impl SettingsRepo for FjallRepo {
    #[tracing::instrument(level = "trace", skip(self, value))]
    async fn set(&self, key: &'static str, value: Arc<[u8]>) -> Result<(), RepoError> {
        self.op(move |inner| {
            let mut tx = inner.db.write_tx();

            tx.insert(&inner.settings, key, value);

            tx.commit()?;

            Ok(())
        })
        .await
    }

    #[tracing::instrument(level = "trace", skip(self))]
    async fn get(&self, key: &'static str) -> Result<Option<Arc<[u8]>>, RepoError> {
        self.op(move |inner| {
            let tx = inner.db.read_tx();

            let opt = tx.get(&inner.settings, key)?;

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
            .map_err(transform_error)?;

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

fn variant_key(hash: &[u8], variant: &str) -> Vec<u8> {
    let mut bytes = hash.to_vec();
    bytes.push(b'/');
    bytes.extend_from_slice(variant.as_bytes());
    bytes
}

fn variant_from_key(hash: &[u8], key: &[u8]) -> Option<String> {
    let prefix_len = hash.len() + 1;
    let variant_bytes = key.get(prefix_len..)?.to_vec();
    String::from_utf8(variant_bytes).ok()
}
