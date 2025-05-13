use path_gen::{PathField, PathItem, PathNode};

use crate::repo::JobId;

#[derive(Clone)]
pub(super) struct QueueJobKey(pub std::borrow::Cow<'static, [u8]>, pub JobId);

#[derive(Debug, thiserror::Error)]
#[error("Error parsing job key")]
pub(super) struct JobKeyError;

impl<'a> PathItem<'a> for QueueJobKey {
    type Error = JobKeyError;

    fn parse(bytes: std::borrow::Cow<'a, [u8]>) -> Result<Self, Self::Error>
    where
        Self: Sized + 'a,
    {
        let len = bytes[0..8].try_into().map_err(|_| JobKeyError)?;
        let len = u64::from_be_bytes(len);
        let len = len as usize;
        let bytes = &bytes[8..];

        let queue_name = Vec::from(&bytes[..len]);

        let job_id = bytes[len..].try_into().map_err(|_| JobKeyError)?;
        let job_id = JobId::from_bytes(job_id);

        Ok(QueueJobKey(std::borrow::Cow::Owned(queue_name), job_id))
    }

    fn to_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        let mut key = (self.0.len() as u64).to_be_bytes().to_vec();
        key.extend(&self.0[..]);
        key.extend(self.1.as_bytes());

        std::borrow::Cow::Owned(key)
    }
}

impl<'a> PathField<'a> for QueueJobKey {}
impl<'a> PathNode<'a> for QueueJobKey {
    const NAME: &'static [u8] = b"queue-job";
}
