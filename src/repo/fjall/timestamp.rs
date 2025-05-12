use path_gen::{PathField, PathItem};
use time::OffsetDateTime;

#[derive(Clone)]
pub(super) struct Timestamp(pub OffsetDateTime, pub Vec<u8>);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing timestamp")]
pub(super) struct TimeError;

impl<'a> PathItem<'a> for Timestamp {
    type Error = TimeError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        let mut bytes = self.0.unix_timestamp_nanos().to_be_bytes().to_vec();
        bytes.extend_from_slice(&self.1);

        std::borrow::Cow::Owned(bytes)
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if bytes.len() < 16 {
            return Err(TimeError);
        }

        let timestamp_bytes = bytes[0..16].try_into().map_err(|_| TimeError)?;

        let timestamp =
            OffsetDateTime::from_unix_timestamp_nanos(i128::from_be_bytes(timestamp_bytes))
                .map_err(|_| TimeError)?;

        Ok(Timestamp(timestamp, bytes[16..].into()))
    }
}

impl<'a> PathField<'a> for Timestamp {}
