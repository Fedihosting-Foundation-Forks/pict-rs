use crate::path_gen::{PathItem, PathNode};
use std::{array::TryFromSliceError, borrow::Cow};

pub(super) struct HealthzKey;

pub(super) struct Healthz(pub u64);

#[derive(Debug, thiserror::Error)]
#[error("Invalid healthz key")]
pub(super) struct HealthzKeyError;

#[derive(Debug, thiserror::Error)]
#[error("Invalid healthz value")]
pub(super) struct HealthzError(#[from] TryFromSliceError);

impl<'a> PathItem<'a> for HealthzKey {
    type Error = HealthzKeyError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(b"healthz")
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] != b"healthz" {
            Err(HealthzKeyError)
        } else {
            Ok(HealthzKey)
        }
    }
}

impl<'a> PathItem<'a> for Healthz {
    type Error = HealthzError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Owned(self.0.to_be_bytes().to_vec())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        bytes[0..8]
            .try_into()
            .map_err(Into::into)
            .map(u64::from_be_bytes)
            .map(Self)
    }
}

impl<'a> PathNode<'a> for HealthzKey {
    const NAME: &'static [u8] = b"healthz-key";
}

impl<'a> PathNode<'a> for Healthz {
    const NAME: &'static [u8] = b"healthz";
}
