use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

pub(super) enum UniqueJob {
    New(&'static str),
    Existing(Vec<u8>),
}

impl<'a> PathItem<'a> for UniqueJob {
    type Error = std::convert::Infallible;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        match self {
            Self::New(new) => Cow::Borrowed(new.as_bytes()),
            Self::Existing(existing) => Cow::Borrowed(existing),
        }
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(Self::Existing(bytes.into_owned()))
    }
}

impl<'a> PathNode<'a> for UniqueJob {
    const NAME: &'static [u8] = b"unique-job";
}
