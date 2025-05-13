use path_gen::{PathField, PathItem, PathNode};

pub(super) struct Variant(pub String);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing variant")]
pub(super) struct VariantError;

impl<'a> PathItem<'a> for Variant {
    type Error = VariantError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        String::from_utf8(bytes.into_owned())
            .map(Self)
            .map_err(|_| VariantError)
    }
}

impl<'a> PathField<'a> for Variant {}
impl<'a> PathNode<'a> for Variant {
    const NAME: &'static [u8] = b"variant";
}
