use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

use crate::repo::Hash;

#[derive(Debug, thiserror::Error)]
#[error("Error parsing Hash")]
pub(crate) struct HashError;

impl<'a> PathItem<'a> for Hash {
    type Error = HashError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Owned(self.to_bytes())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Self::from_bytes(&bytes).ok_or(HashError)
    }
}

impl<'a> PathNode<'a> for Hash {
    const NAME: &'static [u8] = b"hash";
}
