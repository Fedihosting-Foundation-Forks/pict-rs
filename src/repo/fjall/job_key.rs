use path_gen::{PathField, PathItem};

use crate::repo::JobId;

#[derive(Clone)]
pub(super) enum JobKey {
    New(&'static str, JobId),
    Existing(Vec<u8>),
}

impl<'a> PathItem<'a> for JobKey {
    type Error = std::convert::Infallible;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        Ok(JobKey::Existing(bytes.into_owned()))
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match self {
            Self::Existing(bytes) => std::borrow::Cow::Borrowed(bytes),
            Self::New(queue, job_id) => {
                let mut key = queue.as_bytes().to_vec();
                key.extend(job_id.as_bytes());

                std::borrow::Cow::Owned(key)
            }
        }
    }
}

impl<'a> PathField<'a> for JobKey {}
