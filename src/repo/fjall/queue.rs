use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

#[derive(Clone)]
pub(super) struct Queue<'a>(pub Cow<'a, [u8]>);

impl<'a> PathItem<'a> for Queue<'a> {
    type Error = std::convert::Infallible;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(&self.0)
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(Self(bytes))
    }
}

impl<'a> PathNode<'a> for Queue<'a> {
    const NAME: &'static [u8] = b"queue";
}
