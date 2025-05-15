use crate::path_gen::{PathItem, PathNode};
use std::{borrow::Cow, str::Utf8Error, sync::Arc};

pub(super) struct Identifier(pub Arc<str>);
pub(super) struct MigratedIdentifier(pub Identifier);
pub(super) struct MotionIdentifier(pub Identifier);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing identifier")]
pub(super) struct IdentifierError(#[from] Utf8Error);

impl Identifier {
    pub(super) fn new(identifier: &Arc<str>) -> Self {
        Self(Arc::clone(identifier))
    }
}

impl MigratedIdentifier {
    pub(super) fn empty_for_prefix() -> Self {
        MigratedIdentifier(Identifier(Arc::from(String::new())))
    }

    pub(super) fn new(identifier: &Arc<str>) -> Self {
        Self(Identifier::new(identifier))
    }
}

impl MotionIdentifier {
    pub(super) fn new(identifier: &Arc<str>) -> Self {
        Self(Identifier::new(identifier))
    }
}

impl<'a> PathItem<'a> for Identifier {
    type Error = IdentifierError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let s = std::str::from_utf8(&bytes)?;

        Ok(Identifier(Arc::from(String::from(s))))
    }
}

impl<'a> PathItem<'a> for MigratedIdentifier {
    type Error = IdentifierError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        self.0.to_bytes()
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Identifier::parse(bytes).map(Self)
    }
}

impl<'a> PathItem<'a> for MotionIdentifier {
    type Error = IdentifierError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        self.0.to_bytes()
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Identifier::parse(bytes).map(Self)
    }
}

impl<'a> PathNode<'a> for Identifier {
    const NAME: &'static [u8] = b"identifier";
}

impl<'a> PathNode<'a> for MigratedIdentifier {
    const NAME: &'static [u8] = b"migrated-identifier";
}

impl<'a> PathNode<'a> for MotionIdentifier {
    const NAME: &'static [u8] = b"motion-identifier";
}
