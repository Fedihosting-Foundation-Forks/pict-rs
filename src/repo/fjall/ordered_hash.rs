use path_gen::{PathField, PathItem};

use crate::repo::{Hash, OrderedHash};

#[derive(Debug, thiserror::Error)]
#[error("Failed to parse ordered hash")]
pub(crate) struct OrderedHashError;

impl<'a> PathItem<'a> for OrderedHash {
    type Error = OrderedHashError;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let timestamp_bytes = bytes[0..16].try_into().map_err(|_| OrderedHashError)?;
        let timestamp_i128 = i128::from_be_bytes(timestamp_bytes);
        let timestamp = time::OffsetDateTime::from_unix_timestamp_nanos(timestamp_i128)
            .map_err(|_| OrderedHashError)?;

        let hash = Hash::from_bytes(&bytes[16..]).ok_or(OrderedHashError)?;

        Ok(OrderedHash { timestamp, hash })
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        let mut bytes = self.timestamp.unix_timestamp_nanos().to_be_bytes().to_vec();
        bytes.extend(self.hash.to_bytes());
        std::borrow::Cow::Owned(bytes)
    }
}

impl<'a> PathField<'a> for OrderedHash {}
