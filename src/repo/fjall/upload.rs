use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;
use uuid::Uuid;

use super::UploadId;

#[derive(Clone, Copy)]
pub(super) struct Upload(pub UploadId);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing upload id")]
pub(super) struct UploadError(#[from] uuid::Error);

impl<'a> PathItem<'a> for Upload {
    type Error = UploadError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let id = Uuid::from_slice(&bytes)?;

        Ok(Upload(UploadId { id }))
    }
}

impl<'a> PathNode<'a> for Upload {
    const NAME: &'static [u8] = b"upload-id";
}
