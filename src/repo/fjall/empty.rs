use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

pub(super) struct Empty;

#[derive(Debug, thiserror::Error)]
#[error("Nonempty buffer")]
pub(super) struct EmptyError;

impl<'a> PathItem<'a> for Empty {
    type Error = EmptyError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(&[])
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        if bytes.is_empty() {
            Ok(Empty)
        } else {
            Err(EmptyError)
        }
    }
}

impl<'a> PathNode<'a> for Empty {
    const NAME: &'static [u8] = b"empty";
}
