use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

#[derive(Clone)]
pub(super) enum Setting<'a> {
    New(&'static str),
    Existing(Cow<'a, [u8]>),
}
impl<'a> PathItem<'a> for Setting<'a> {
    type Error = std::convert::Infallible;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        match self {
            Self::New(queue_name) => Cow::Borrowed(queue_name.as_bytes()),
            Self::Existing(existing) => Cow::Borrowed(existing),
        }
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(Self::Existing(bytes))
    }
}
impl<'a> PathNode<'a> for Setting<'a> {
    const NAME: &'static [u8] = b"setting";
}
