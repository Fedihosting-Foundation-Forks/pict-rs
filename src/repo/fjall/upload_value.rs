use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

use super::InnerUploadResult;

pub(super) enum UploadValue {
    Pending,
    Result(InnerUploadResult),
}

#[derive(Debug, thiserror::Error)]
#[error("Error parsing upload result")]
pub(super) struct UploadValueError(#[from] serde_json::Error);

impl<'a> PathItem<'a> for UploadValue {
    type Error = UploadValueError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        match self {
            Self::Pending => Cow::Borrowed(b"1"),
            Self::Result(upload_result) => {
                let bytes = serde_json::to_vec(upload_result).expect("serialize json");
                Cow::Owned(bytes)
            }
        }
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if &bytes[..] == b"1" {
            Ok(Self::Pending)
        } else {
            let inner = serde_json::from_slice(&bytes)?;

            Ok(Self::Result(inner))
        }
    }
}
impl<'a> PathNode<'a> for UploadValue {
    const NAME: &'static [u8] = b"upload-value";
}
