use path_gen::{PathItem, PathNode};

use crate::repo::Hash;

#[derive(Clone)]
pub(super) struct HashVariant(pub Hash, pub String);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing hash variant")]
pub(super) struct HashVariantError;

impl<'a> PathItem<'a> for HashVariant {
    type Error = HashVariantError;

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
        let hash_len_bytes = bytes[0..8].try_into().map_err(|_| HashVariantError)?;
        let hash_len = u64::from_be_bytes(hash_len_bytes);

        let hash_len: usize = hash_len.try_into().map_err(|_| HashVariantError)?;

        let bytes = &bytes[8..];

        let hash = Hash::from_bytes(&bytes[..hash_len]).ok_or(HashVariantError)?;

        let bytes = &bytes[hash_len..];

        let variant = std::str::from_utf8(bytes).map_err(|_| HashVariantError)?;

        Ok(Self(hash, String::from(variant)))
    }
}
impl<'a> PathNode<'a> for HashVariant {
    const NAME: &'static [u8] = b"hash-variant";
}
