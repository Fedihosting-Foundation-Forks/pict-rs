use crate::path_gen::{PathItem, PathNode};
use std::borrow::Cow;

use super::Timestamp;

pub(super) struct Created(pub Timestamp);

impl<'a> PathItem<'a> for Created {
    type Error = <Timestamp as PathItem<'a>>::Error;

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Timestamp::parse(bytes).map(Created)
    }

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        self.0.to_bytes()
    }
}

impl<'a> PathNode<'a> for Created {
    const NAME: &'static [u8] = b"created";
}
