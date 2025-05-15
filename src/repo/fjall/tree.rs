use crate::path_gen::{DeconstructError, PathGen, PathItem, PathNode};
use fjall::{ReadTransaction, TransactionalPartitionHandle, WriteTransaction};
use std::borrow::Cow;

pub(super) struct Tree<'a, M> {
    partition: &'a TransactionalPartitionHandle,
    mapping: M,
}

pub(super) trait Mapping {
    type Error: From<DeconstructError>
        + for<'k> From<<Self::Key as PathItem<'k>>::Error>
        + for<'v> From<<Self::Value as PathItem<'v>>::Error>;

    type Key: for<'a> PathNode<'a>;
    type Value: for<'a> PathNode<'a>;

    fn key_path(&self, key: Self::Key) -> Vec<u8> {
        PathGen.push(key).prefix::<Self::Value>().to_bytes()
    }

    fn key_prefix(&self, _key: Self::Key) -> Vec<u8> {
        PathGen.prefix::<Self::Key>().to_bytes()
    }

    fn parse_key_path(key_path_bytes: &[u8]) -> Result<Self::Key, Self::Error> {
        let parser = PathGen::parser()
            .push::<Self::Key>()
            .prefix::<Self::Value>();

        let key_path = parser.parse::<Self::Error>(key_path_bytes)?;

        let (_root, key) = key_path.pop().split();

        Ok(key)
    }

    fn tree(self, partition: &TransactionalPartitionHandle) -> Tree<'_, Self>
    where
        Self: Sized,
    {
        Tree {
            partition,
            mapping: self,
        }
    }
}

impl<'a, M> Tree<'a, M> {
    pub(super) fn insert(&self, transaction: &mut WriteTransaction, key: M::Key, value: M::Value)
    where
        M: Mapping,
    {
        transaction.insert(
            self.partition,
            self.mapping.key_path(key),
            value.to_bytes().into_owned(),
        );
    }

    pub(super) fn contains_key(
        &self,
        transaction: &mut WriteTransaction,
        key: M::Key,
    ) -> fjall::Result<bool>
    where
        M: Mapping,
    {
        transaction.contains_key(self.partition, self.mapping.key_path(key))
    }

    pub(super) fn read_contains_key(
        &self,
        transaction: &ReadTransaction,
        key: M::Key,
    ) -> fjall::Result<bool>
    where
        M: Mapping,
    {
        transaction.contains_key(self.partition, self.mapping.key_path(key))
    }

    pub(super) fn get(
        &self,
        transaction: &ReadTransaction,
        key: M::Key,
    ) -> fjall::Result<Option<M::Value>>
    where
        M: Mapping,
    {
        let opt = transaction.get(self.partition, self.mapping.key_path(key))?;

        Ok(opt.and_then(|slice| M::Value::parse(Cow::Owned(slice.to_vec())).ok()))
    }

    pub(super) fn write_get(
        &self,
        transaction: &mut WriteTransaction,
        key: M::Key,
    ) -> fjall::Result<Option<M::Value>>
    where
        M: Mapping,
    {
        let opt = transaction.get(self.partition, self.mapping.key_path(key))?;

        Ok(opt.and_then(|slice| M::Value::parse(Cow::Owned(slice.to_vec())).ok()))
    }

    pub(super) fn remove(&self, transaction: &mut WriteTransaction, key: M::Key)
    where
        M: Mapping,
    {
        transaction.remove(self.partition, self.mapping.key_path(key));
    }

    pub(super) fn read_prefix<'b>(
        &'b self,
        transaction: &'b ReadTransaction,
        key: M::Key,
    ) -> impl DoubleEndedIterator<Item = fjall::Result<(M::Key, M::Value)>> + 'static
    where
        M: Mapping,
    {
        transaction
            .prefix(self.partition, self.mapping.key_prefix(key))
            .filter_map(|res| {
                res.map(|(key_slice, value_slice)| {
                    let key = M::parse_key_path(&key_slice).ok()?;
                    let value = M::Value::parse(Cow::Owned(value_slice.to_vec())).ok()?;

                    Some((key, value))
                })
                .transpose()
            })
    }

    pub(super) fn prefix<'b>(
        &'b self,
        transaction: &'b mut WriteTransaction,
        key: M::Key,
    ) -> impl DoubleEndedIterator<Item = fjall::Result<(M::Key, M::Value)>> + 'b
    where
        M: Mapping,
    {
        transaction
            .prefix(self.partition, self.mapping.key_prefix(key))
            .filter_map(|res| {
                res.map(|(key_slice, value_slice)| {
                    let key = M::parse_key_path(&key_slice).ok()?;
                    let value = M::Value::parse(Cow::Owned(value_slice.to_vec())).ok()?;

                    Some((key, value))
                })
                .transpose()
            })
    }
}
