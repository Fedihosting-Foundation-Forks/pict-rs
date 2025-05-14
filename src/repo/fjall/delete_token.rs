use path_gen::{PathField, PathItem, PathNode};

use crate::repo::DeleteToken;

#[derive(Debug, thiserror::Error)]
#[error("Error parsing delete token")]
pub(crate) struct DeleteTokenError;

impl<'a> PathItem<'a> for DeleteToken {
    type Error = DeleteTokenError;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Self::from_slice(&bytes).ok_or(DeleteTokenError)
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Owned(self.to_bytes())
    }
}

impl<'a> PathField<'a> for DeleteToken {}
impl<'a> PathNode<'a> for DeleteToken {
    const NAME: &'static [u8] = b"delete-token";
}
