use std::time::SystemTime;

use hyper::Method;
use ouroblob_signature::parse_basic;
use serde::Deserialize;

use crate::Bucket;
use crate::Error;
use crate::bucket::Call;
use crate::bucket::MAX_TEXT;
use crate::bucket::parse;

/// Some of the objects in a bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectList {
    /// The objects, in the order of their names.
    pub objects: Vec<ListedObject>,
    /// Whether there are more after them.
    pub has_more: bool,
}

/// An object in a bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    /// Its name.
    pub name: String,
    /// The number of bytes in it.
    pub length: u64,
    /// When it was written, by the clock of the server.
    pub written: SystemTime,
}

/// An upload that is neither finished nor aborted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedUpload {
    /// The name that the object would have.
    pub name: String,
    /// Tells it from others with that name.
    pub id: String,
    /// When it was started, by the clock of the server.
    pub started: SystemTime,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ObjectsBody {
    #[serde(default)]
    contents: Vec<ObjectBody>,
    is_truncated: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ObjectBody {
    key: String,
    size: u64,
    last_modified: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UploadsBody {
    #[serde(default)]
    upload: Vec<UploadBody>,
    is_truncated: bool,
    #[serde(default)]
    next_key_marker: String,
    #[serde(default)]
    next_upload_id_marker: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UploadBody {
    key: String,
    upload_id: String,
    initiated: String,
}

impl Bucket {
    /// Lists up to 1000 objects whose names start with `prefix` and come after `after`.
    ///
    /// Some servers need a while until what was just written is in the list, or what was
    /// deleted isn't.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used.
    pub async fn list(&self, prefix: &str, after: &str) -> Result<ObjectList, Error> {
        let query: &[_] = &[("list-type", "2"), ("prefix", prefix), ("start-after", after)];
        let query = if after.is_empty() { &query[..2] } else { query };
        let answer = self.send(Call { query, limit: MAX_TEXT, ..Call::default() }).await?;
        let body: ObjectsBody = parse(&answer.body)?;
        let object = |object: ObjectBody| {
            let written = parse_time(&object.last_modified)?;
            Ok(ListedObject { name: object.key, length: object.size, written })
        };
        let objects: Vec<_> = body.contents.into_iter().map(object).collect::<Result<_, _>>()?;
        // Whoever goes on after the last one must not start again
        if body.is_truncated && objects.last().is_none_or(|last| &*last.name <= after) {
            return Err(Error::Unavailable("the server lists the same objects again".to_owned()));
        }
        Ok(ObjectList { objects, has_more: body.is_truncated })
    }

    /// Lists the uploads whose names start with `prefix`, and that are neither finished nor
    /// aborted: at least some of them, if there are any.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used.
    pub async fn uploads(&self, prefix: &str) -> Result<Vec<ListedUpload>, Error> {
        let (mut uploads, mut name, mut id) = (Vec::new(), String::new(), String::new());
        loop {
            let query: &[_] =
                &[("uploads", ""), ("prefix", prefix), ("key-marker", &name), ("upload-id-marker", &id)];
            let query = if name.is_empty() { &query[..2] } else { query };
            let answer = self.send(Call { query, limit: MAX_TEXT, ..Call::default() }).await?;
            let body: UploadsBody = parse(&answer.body)?;
            for upload in body.upload {
                let started = parse_time(&upload.initiated)?;
                uploads.push(ListedUpload { name: upload.key, id: upload.upload_id, started });
            }
            let next = (body.next_key_marker, body.next_upload_id_marker);
            if !body.is_truncated || next.0.is_empty() || (&next.0, &next.1) == (&name, &id) {
                return Ok(uploads);
            }
            (name, id) = next;
        }
    }

    /// Deletes the parts of an upload. One that is gone already is fine.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used.
    pub async fn upload_abort(&self, name: &str, id: &str) -> Result<(), Error> {
        let query = &[("uploadId", id)];
        let call = Call { method: Method::DELETE, name, query, limit: MAX_TEXT, ..Call::default() };
        match self.send(call).await {
            Err(Error::Refused { code, .. }) if code == "NoSuchUpload" => Ok(()),
            Err(Error::NotFound(_)) | Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

/// Reads a time such as `2013-05-24T00:00:00.000Z`.
fn parse_time(text: &str) -> Result<SystemTime, Error> {
    let seconds = text.split(['.', 'Z']).next().unwrap_or_default().replace(['-', ':'], "");
    let wrong = || Error::Unavailable(format!("the server has a time that makes no sense: {text:?}"));
    parse_basic(&format!("{seconds}Z")).ok_or_else(wrong)
}

#[cfg(all(test, not(compio_sim)))]
#[path = "tests/list.rs"]
mod tests;
