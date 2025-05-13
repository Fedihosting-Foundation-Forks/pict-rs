use path_gen::{PathField, PathItem, PathNode};

use crate::repo::Hash;

pub(super) struct Variant(pub Hash, pub String);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing variant")]
pub(super) struct VariantError;

impl<'a> PathItem<'a> for Variant {
    type Error = VariantError;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        let hash = self.0.to_bytes();
        let hash_len = u64::try_from(hash.len()).expect("hash is reasonable length");
        let variant = self.1.as_bytes();

        let mut out = Vec::with_capacity(8 + hash.len() + variant.len());

        out.extend(hash_len.to_be_bytes());
        out.extend(hash);
        out.extend(variant);

        std::borrow::Cow::Owned(out)
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let hash_len_bytes = bytes[0..8].try_into().map_err(|_| VariantError)?;
        let hash_len = u64::from_be_bytes(hash_len_bytes);

        let hash_len: usize = hash_len.try_into().map_err(|_| VariantError)?;

        let bytes = &bytes[8..];

        let hash = Hash::from_bytes(&bytes[..hash_len]).ok_or(VariantError)?;

        let bytes = &bytes[hash_len..];

        let variant = std::str::from_utf8(bytes).map_err(|_| VariantError)?;

        Ok(Self(hash, variant.to_string()))
    }
}

impl<'a> PathField<'a> for Variant {}
impl<'a> PathNode<'a> for Variant {
    const NAME: &'static [u8] = b"variant";
}
