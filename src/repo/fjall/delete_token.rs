use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

use crate::repo::DeleteToken;

#[derive(Debug, thiserror::Error)]
#[error("Error parsing delete token")]
pub(crate) struct DeleteTokenError;

impl<'a> PathItem<'a> for DeleteToken {
    type Error = DeleteTokenError;

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Self::from_slice(&bytes).ok_or(DeleteTokenError)
    }

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Owned(self.to_bytes())
    }
}

impl<'a> PathNode<'a> for DeleteToken {
    const NAME: &'static [u8] = b"delete-token";
}
