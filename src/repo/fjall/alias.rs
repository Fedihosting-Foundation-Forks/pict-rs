use path_gen::{PathField, PathItem, PathNode};

use crate::repo::Alias;

#[derive(Debug, thiserror::Error)]
#[error("Error parsing alias")]
pub(crate) struct AliasError;

impl<'a> PathItem<'a> for Alias {
    type Error = AliasError;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Self::from_slice(&bytes).ok_or(AliasError)
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Owned(self.to_bytes())
    }
}

impl<'a> PathField<'a> for Alias {}
impl<'a> PathNode<'a> for Alias {
    const NAME: &'static [u8] = b"alias";
}
