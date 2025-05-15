use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

use super::Timestamp;

pub(super) struct Accessed(pub Timestamp);

impl<'a> PathItem<'a> for Accessed {
    type Error = <Timestamp as PathItem<'a>>::Error;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        self.0.to_bytes()
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Timestamp::parse(bytes).map(Self)
    }
}
impl<'a> PathNode<'a> for Accessed {
    const NAME: &'static [u8] = b"accessed";
}
