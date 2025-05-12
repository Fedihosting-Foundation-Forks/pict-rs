use std::{borrow::Cow, marker::PhantomData, ops::Bound};

use fjall::{
    ReadTransaction, Slice, TransactionalKeyspace, TransactionalPartitionHandle, WriteTransaction,
};
use path_gen::{Field, PathField, PathGen, PathParser};

pub(super) struct MappingAlreadyExists;

pub(super) struct BidirectionalMapping<K, V> {
    partition: TransactionalPartitionHandle,
    _phantom: PhantomData<(K, V)>,
}

impl<K, V> Clone for BidirectionalMapping<K, V> {
    fn clone(&self) -> Self {
        Self {
            partition: self.partition.clone(),
            _phantom: PhantomData,
        }
    }

    fn clone_from(&mut self, source: &Self) {
        self.partition.clone_from(&source.partition)
    }
}

const FORWARD_ROOT: PathGen<'static> = PathGen::new("forward");
const INVERSE_ROOT: PathGen<'static> = PathGen::new("inverse");

type ValuePath<V> = Field<PathGen<'static>, V>;

impl<K, V> BidirectionalMapping<K, V> {
    const fn value_path_parser() -> PathParser<ValuePath<V>>
    where
        V: for<'a> PathField<'a>,
    {
        PathGen::parser().field::<V>()
    }

    const fn value_path(value: V) -> ValuePath<V>
    where
        V: for<'v> PathField<'v>,
    {
        INVERSE_ROOT.field(value)
    }

    pub(super) fn open(db: &TransactionalKeyspace, name: &str) -> fjall::Result<Self> {
        let partition = db.open_partition(name, Default::default())?;

        Ok(Self {
            partition,
            _phantom: PhantomData,
        })
    }

    pub(super) fn len(&self, transaction: &ReadTransaction) -> fjall::Result<usize> {
        Ok(transaction.len(&self.partition)? / 2)
    }

    pub(super) fn insert_unique(
        &self,
        transaction: &mut WriteTransaction,
        key: K,
        value: V,
    ) -> fjall::Result<Result<(), MappingAlreadyExists>>
    where
        K: for<'k> PathField<'k>,
        V: for<'v> PathField<'v>,
    {
        let forward_value = Slice::from(value.to_bytes().into_owned());
        let inverse_value = key.to_bytes().into_owned();

        let forward_key = FORWARD_ROOT.field(key).to_bytes();
        let inverse_key = Self::value_path(value).to_bytes();

        let prev = transaction.fetch_update(&self.partition, forward_key, |old_value| {
            if old_value.is_some() {
                old_value.cloned()
            } else {
                Some(forward_value.clone())
            }
        })?;

        if prev.is_some() {
            Ok(Err(MappingAlreadyExists))
        } else {
            transaction.insert(&self.partition, inverse_key, inverse_value);

            Ok(Ok(()))
        }
    }

    pub(super) fn overwrite(
        &self,
        transaction: &mut WriteTransaction,
        key: K,
        value: V,
    ) -> fjall::Result<()>
    where
        K: for<'k> PathField<'k>,
        V: for<'v> PathField<'v>,
    {
        let forward_value = value.to_bytes().into_owned();
        let inverse_value = key.to_bytes().into_owned();

        let forward_key = Slice::from(FORWARD_ROOT.field(key).to_bytes());
        let inverse_key = Self::value_path(value).to_bytes();

        let prev = transaction.get(&self.partition, forward_key.clone())?;

        transaction.insert(&self.partition, forward_key, forward_value);

        if let Some(old_value) = prev {
            transaction.remove(&self.partition, old_value);
        }

        transaction.insert(&self.partition, inverse_key, inverse_value);

        Ok(())
    }

    pub(super) fn get(&self, transaction: &ReadTransaction, key: K) -> fjall::Result<Option<V>>
    where
        K: for<'k> PathField<'k>,
        V: 'static + for<'v> PathField<'v>,
    {
        let forward_path = FORWARD_ROOT.field(key);
        let opt = transaction.get(&self.partition, forward_path.to_bytes().as_slice())?;

        Ok(opt.and_then(|slice| V::parse(Cow::Borrowed(&slice)).ok()))
    }

    pub(super) fn range_by_value<'b>(
        &'b self,
        transaction: &'b ReadTransaction,
        (lower, upper): (Bound<V>, Bound<V>),
    ) -> impl DoubleEndedIterator<Item = fjall::Result<(K, V)>> + 'static
    where
        V: 'static + for<'v> PathField<'v>,
        K: 'static + for<'k> PathField<'k>,
    {
        let lower = lower.map(|value| Self::value_path(value).to_bytes());
        let upper = upper.map(|value| Self::value_path(value).to_bytes());

        transaction
            .range(&self.partition, (lower, upper))
            .filter_map(|res| {
                res.map(|(value_path_slice, key)| {
                    let key = K::parse(Cow::Borrowed(&key)).ok()?;

                    let value_path = Self::value_path_parser()
                        .parse::<Box<dyn std::error::Error>>(&value_path_slice)
                        .ok()?;

                    let (_, value) = value_path.split();

                    Some((key, value))
                })
                .transpose()
            })
    }

    pub(super) fn get_keys_range(
        &self,
        transaction: &ReadTransaction,
        range: (Bound<V>, Bound<V>),
    ) -> impl DoubleEndedIterator<Item = fjall::Result<K>> + 'static
    where
        V: 'static + for<'v> PathField<'v>,
        K: 'static + for<'k> PathField<'k>,
    {
        self.range_by_value(transaction, range)
            .map(|res| res.map(|(k, _)| k))
    }

    pub(super) fn remove_by_value(
        &self,
        transaction: &mut WriteTransaction,
        value: V,
    ) -> fjall::Result<()>
    where
        K: for<'k> PathField<'k>,
        V: for<'v> PathField<'v>,
    {
        let inverse_key = Slice::from(Self::value_path(value).to_bytes());

        if let Some(key) = transaction.get(&self.partition, inverse_key.clone())? {
            transaction.remove(&self.partition, inverse_key);

            if let Ok(key) = K::parse(Cow::Borrowed(&key)) {
                let forward_key = FORWARD_ROOT.field(key).to_bytes();
                transaction.remove(&self.partition, forward_key);
            }
        }

        Ok(())
    }

    pub(super) fn remove(&self, transaction: &mut WriteTransaction, key: K) -> fjall::Result<()>
    where
        K: for<'k> PathField<'k>,
        V: for<'v> PathField<'v>,
    {
        let forward_key = Slice::from(FORWARD_ROOT.field(key).to_bytes());

        if let Some(value) = transaction.get(&self.partition, forward_key.clone())? {
            transaction.remove(&self.partition, forward_key);

            if let Ok(value) = V::parse(Cow::Borrowed(&value)) {
                let inverse_key = Self::value_path(value).to_bytes();
                transaction.remove(&self.partition, inverse_key);
            }
        }

        Ok(())
    }
}
