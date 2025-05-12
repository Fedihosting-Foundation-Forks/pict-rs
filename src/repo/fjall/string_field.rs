use std::str::FromStr;

use path_gen::{PathField, PathItem};

pub(super) struct StringField<S>(pub S);

#[derive(Debug)]
pub(super) enum StringFieldError<E> {
    Utf8(std::str::Utf8Error),
    Custom(E),
}

impl<E> std::fmt::Display for StringFieldError<E>
where
    E: std::fmt::Display,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Utf8(e) => e.fmt(f),
            Self::Custom(e) => e.fmt(f),
        }
    }
}

impl<E> std::error::Error for StringFieldError<E>
where
    E: std::error::Error + 'static,
{
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Utf8(e) => Some(e),
            Self::Custom(e) => Some(e),
        }
    }
}

impl<'a, S> PathItem<'a> for StringField<S>
where
    S: FromStr + AsRef<str>,
    S::Err: std::error::Error + 'static,
{
    type Error = StringFieldError<<S as FromStr>::Err>;

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Borrowed(self.0.as_ref().as_bytes())
    }

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let s = std::str::from_utf8(bytes.as_ref()).map_err(StringFieldError::Utf8)?;

        s.parse::<S>().map_err(StringFieldError::Custom).map(Self)
    }
}

impl<'a, S> PathField<'a> for StringField<S> where StringField<S>: PathItem<'a> {}
