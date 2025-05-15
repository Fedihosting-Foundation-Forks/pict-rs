use crate::path_gen::{PathItem, PathNode};
use std::{borrow::Cow, str::Utf8Error};

pub(super) struct Variant(pub String);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing variant")]
pub(super) struct VariantError(#[from] Utf8Error);

impl<'a> PathItem<'a> for Variant {
    type Error = VariantError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        match bytes {
            Cow::Borrowed(bytes) => std::str::from_utf8(bytes)
                .map(String::from)
                .map(Self)
                .map_err(VariantError),
            Cow::Owned(bytes) => String::from_utf8(bytes)
                .map(Self)
                .map_err(|e| e.utf8_error())
                .map_err(VariantError),
        }
    }
}

impl<'a> PathNode<'a> for Variant {
    const NAME: &'static [u8] = b"variant";
}
