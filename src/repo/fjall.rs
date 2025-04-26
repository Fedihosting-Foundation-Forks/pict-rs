use fjall::{
    Config, ReadTransaction, Slice, TransactionalKeyspace, TransactionalPartitionHandle,
    WriteTransaction,
};
use futures_core::stream::LocalBoxStream;
use std::{path::PathBuf, sync::Arc};
use url::Url;

use crate::stream::from_unsend_iterator;

use super::{
    notification_map::NotificationMap, Alias, AliasAccessRepo, BaseRepo, ProxyAlreadyExists,
    ProxyRepo, RepoError,
};

pub(crate) struct FjallRepo {
    inner: Arc<FjallInner>,
}

#[derive(Clone)]
struct FjallInner {
    proxies: BidirectionalMapping,
    alias_accesses: BidirectionalMapping,
    notifications: NotificationMap,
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
                notifications: NotificationMap::new(),
                db,
            }),
        })
    }

    async fn op<F, Out>(&self, function: F) -> Result<Out, RepoError>
    where
        F: Fn(&FjallInner) -> Result<Out, FjallError> + Send + 'static,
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
