use path_gen::{PathField, PathItem};

pub(super) struct Json<J>(pub J);

#[derive(Debug, thiserror::Error)]
#[error("Failed to parse json")]
pub(super) struct JsonError;

impl<'a, J> PathItem<'a> for Json<J>
where
    J: serde::ser::Serialize + serde::de::DeserializeOwned,
{
    type Error = JsonError;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        serde_json::from_slice(&bytes)
            .map(Json)
            .map_err(|_| JsonError)
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        std::borrow::Cow::Owned(serde_json::to_vec(&self.0).expect("serialize json"))
    }
}

impl<'a, J> PathField<'a> for Json<J> where J: serde::ser::Serialize + serde::de::DeserializeOwned {}
