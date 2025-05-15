use crate::path_gen::{PathItem, PathNode};
use std::{array::TryFromSliceError, borrow::Cow};

use crate::repo::JobId;

#[derive(Debug, thiserror::Error)]
#[error("Error parsing job id key")]
pub(crate) struct JobIdError(#[from] TryFromSliceError);

impl<'a> PathItem<'a> for JobId {
    type Error = JobIdError;

    fn to_bytes(&self) -> Cow<'_, [u8]> {
        Cow::Borrowed(self.0.as_bytes())
    }

    fn parse(bytes: Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        bytes
            .as_ref()
            .try_into()
            .map(JobId::from_bytes)
            .map_err(Into::into)
    }
}

impl<'a> PathNode<'a> for JobId {
    const NAME: &'static [u8] = b"job-id";
}
