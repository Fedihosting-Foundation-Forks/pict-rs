use crate::path_gen::{PathItem, PathNode};
use std::{borrow::Cow, str::Utf8Error, sync::Arc};

pub(super) struct Blurhash(pub Arc<str>);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing blurhash")]
pub(super) struct BlurhashError(#[from] Utf8Error);

impl<'a> PathItem<'a> for Blurhash {
    type Error = BlurhashError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        match bytes {
            Cow::Borrowed(s) => std::str::from_utf8(s)
                .map_err(Into::into)
                .map(String::from)
                .map(Arc::from)
                .map(Self),
            Cow::Owned(s) => String::from_utf8(s)
                .map_err(|e| e.utf8_error())
                .map_err(Into::into)
                .map(Arc::from)
                .map(Self),
        }
    }
}

impl<'a> PathNode<'a> for Blurhash {
    const NAME: &'static [u8] = b"blurhash";
}
