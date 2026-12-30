use futures_util::StreamExt;
use futures_util::stream;

use crate::Store;
use crate::address::check_name;
use crate::answer;
use crate::answer::Answer;
use crate::gateway::Gateway;
use crate::objects::etag_to_delete;
use crate::payload::Payload;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::xml::Xml;
use crate::xml_request;
use crate::xml_request::Delete;
use crate::xml_request::ObjectToDelete;
use crate::xml_request::malformed;

/// The most objects that one request can delete.
const MAX_OBJECTS: usize = 1000;
/// How many of them are deleted at the same time.
const AT_ONCE: usize = 16;

impl<S: Store> Gateway<S> {
    /// Deletes many objects, and tells which of them it couldn't delete.
    pub(crate) async fn delete_objects(&self, bucket: &str, payload: Payload<'_>) -> Result<Answer, S3Error> {
        let Delete { objects, quiet } = xml_request::read(payload).await?;
        if objects.is_empty()
            || objects.len() > MAX_OBJECTS
            || objects.iter().any(|object| object.key.is_empty())
        {
            return Err(malformed("One request deletes from 1 to 1000 objects, each with a key."));
        }
        self.store.bucket_get(bucket).await?;
        let deletions =
            stream::iter(&objects).map(|object| self.delete_one(bucket, object)).buffered(AT_ONCE);
        let results: Vec<_> = deletions.collect().await;
        Ok(answer::xml(Xml::document("DeleteResult", |xml| {
            for (ObjectToDelete { key, .. }, result) in objects.iter().zip(&results) {
                match result {
                    Ok(()) if quiet => {}
                    Ok(()) => xml.element("Deleted", |xml| xml.text("Key", key)),
                    Err(error) => xml.element("Error", |xml| {
                        xml.text("Key", key);
                        xml.text("Code", format_args!("{:?}", error.code));
                        xml.text("Message", &error.message);
                    }),
                }
            }
        })))
    }

    async fn delete_one(&self, bucket: &str, object: &ObjectToDelete) -> Result<(), S3Error> {
        if object.version_id.as_ref().is_some_and(|version| version != "null") {
            return Err(S3Error::new(Code::NoSuchVersion, "The version does not exist."));
        }
        if object.last_modified_time.is_some() || object.size.is_some() {
            return Err(S3Error::not_implemented("This condition of a delete"));
        }
        check_name(&object.key)?;
        let etag = object.etag.as_deref().and_then(etag_to_delete);
        Ok(self.store.object_delete(bucket, &object.key, etag).await?)
    }
}

#[cfg(test)]
#[path = "tests/delete_objects.rs"]
mod tests;
