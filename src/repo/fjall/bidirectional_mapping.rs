use std::{borrow::Cow, ops::Bound};

use crate::path_gen::{DeconstructError, PathGen, PathItem, PathNode};
use fjall::{ReadTransaction, Slice, TransactionalPartitionHandle, WriteTransaction};

pub(super) struct MappingAlreadyExists;

pub(super) trait Mapping {
    type Error: From<DeconstructError>
        + for<'k> From<<Self::Key as PathItem<'k>>::Error>
        + for<'v> From<<Self::Value as PathItem<'v>>::Error>
        + From<fjall::Error>;

    type Key: for<'k> PathNode<'k>;
    type Value: for<'v> PathNode<'v>;

    fn key_path(&self, key: Self::Key) -> Vec<u8> {
        PathGen.push(key).prefix::<Self::Value>().to_bytes()
    }
    fn key_prefix(&self) -> Vec<u8> {
        PathGen.prefix::<Self::Key>().to_bytes()
    }
    fn value_path(&self, value: Self::Value) -> Vec<u8> {
        PathGen.push(value).prefix::<Self::Key>().to_bytes()
    }
    fn value_from_path(value_path: &[u8]) -> Result<Self::Value, Self::Error> {
        let parser = PathGen::parser()
            .push::<Self::Value>()
            .prefix::<Self::Key>();

        let path = parser.parse::<Self::Error>(value_path)?;

        let (_root, value) = path.pop().split();

        Ok(value)
    }

    fn bidirectional(self, partition: &TransactionalPartitionHandle) -> Bidirectional<'_, Self>
    where
        Self: Sized,
    {
        Bidirectional {
            partition,
            mapping: self,
        }
    }
}

pub(super) struct Bidirectional<'a, M> {
    partition: &'a TransactionalPartitionHandle,
    mapping: M,
}

impl<'a, M> Bidirectional<'a, M> {
    pub(super) fn len(&self, transaction: &ReadTransaction) -> fjall::Result<usize>
    where
        M: Mapping,
    {
        Ok(transaction
            .prefix(self.partition, self.mapping.key_prefix())
            .count())
    }

    pub(super) fn insert_unique(
        &self,
        transaction: &mut WriteTransaction,
        key: M::Key,
        value: M::Value,
    ) -> fjall::Result<Result<(), MappingAlreadyExists>>
    where
        M: Mapping,
    {
        let forward_value = Slice::from(value.to_bytes().into_owned());
        let inverse_value = key.to_bytes().into_owned();

        let prev =
            transaction.fetch_update(self.partition, self.mapping.key_path(key), |old_value| {
                if old_value.is_some() {
                    old_value.cloned()
                } else {
                    Some(forward_value.clone())
                }
            })?;

        if prev.is_some() {
            Ok(Err(MappingAlreadyExists))
        } else {
            transaction.insert(
                self.partition,
                self.mapping.value_path(value),
                inverse_value,
            );

            Ok(Ok(()))
        }
    }

    pub(super) fn overwrite(
        &self,
        transaction: &mut WriteTransaction,
        key: M::Key,
        value: M::Value,
    ) -> fjall::Result<()>
    where
        M: Mapping,
    {
        let forward_value = value.to_bytes().into_owned();
        let inverse_value = key.to_bytes().into_owned();

        let forward_key = Slice::from(self.mapping.key_path(key));
        let inverse_key = self.mapping.value_path(value);

        let prev = transaction.get(self.partition, forward_key.clone())?;

        transaction.insert(self.partition, forward_key, forward_value);

        if let Some(old_value) = prev {
            transaction.remove(self.partition, old_value);
        }

        transaction.insert(self.partition, inverse_key, inverse_value);

        Ok(())
    }

    pub(super) fn get(
        &self,
        transaction: &ReadTransaction,
        key: M::Key,
    ) -> Result<Option<M::Value>, M::Error>
    where
        M: Mapping,
    {
        transaction
            .get(self.partition, self.mapping.key_path(key))?
            .map(|slice| M::Value::parse(Cow::Owned(slice.to_vec())))
            .transpose()
            .map_err(M::Error::from)
    }

    pub(super) fn range_by_value<'b>(
        &'b self,
        transaction: &'b ReadTransaction,
        (lower, upper): (Bound<M::Value>, Bound<M::Value>),
    ) -> impl DoubleEndedIterator<Item = Result<(M::Key, M::Value), M::Error>> + 'static
    where
        M: Mapping,
        M::Key: 'static,
        M::Value: 'static,
    {
        let lower = lower.map(|value| self.mapping.value_path(value));
        let upper = upper.map(|value| self.mapping.value_path(value));

        transaction
            .range(self.partition, (lower, upper))
            .filter_map(|res| {
                res.map_err(M::Error::from)
                    .and_then(|(value_path_slice, key)| {
                        if let Ok(value) = M::value_from_path(&value_path_slice) {
                            let key = M::Key::parse(Cow::Borrowed(&key))?;

                            Ok(Some((key, value)))
                        } else {
                            Ok(None)
                        }
                    })
                    .transpose()
            })
    }

    pub(super) fn remove_by_value(
        &self,
        transaction: &mut WriteTransaction,
        value: M::Value,
    ) -> fjall::Result<()>
    where
        M: Mapping,
    {
        let inverse_key = Slice::from(self.mapping.value_path(value));

        if let Some(key) = transaction.get(self.partition, inverse_key.clone())? {
            transaction.remove(self.partition, inverse_key);

            if let Ok(key) = M::Key::parse(Cow::Borrowed(&key)) {
                transaction.remove(self.partition, self.mapping.key_path(key));
            }
        }

        Ok(())
    }

    pub(super) fn remove(
        &self,
        transaction: &mut WriteTransaction,
        key: M::Key,
    ) -> fjall::Result<()>
    where
        M: Mapping,
    {
        let forward_key = Slice::from(self.mapping.key_path(key));

        if let Some(value) = transaction.get(self.partition, forward_key.clone())? {
            transaction.remove(self.partition, forward_key);

            if let Ok(value) = M::Value::parse(Cow::Borrowed(&value)) {
                transaction.remove(self.partition, self.mapping.value_path(value));
            }
        }

        Ok(())
    }
}
