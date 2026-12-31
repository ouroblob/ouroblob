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

/// Some of the uploads in a bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadList {
    /// The uploads, in the order of their names.
    pub uploads: Vec<ListedUpload>,
    /// Whether there are more after them.
    pub has_more: bool,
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
        // Whoever deletes what nobody knows must get nothing that belongs to others. And whoever
        // goes on after the last one must not start again
        let mut last = after;
        for ListedObject { name, .. } in &objects {
            if !name.starts_with(prefix) || &**name <= last {
                return Err(not_asked_for());
            }
            last = name;
        }
        if body.is_truncated && objects.is_empty() {
            return Err(not_asked_for());
        }
        Ok(ObjectList { objects, has_more: body.is_truncated })
    }

    /// Lists up to 1000 uploads whose names start with `prefix`, and that are neither finished
    /// nor aborted. Once these are, it lists those after them.
    ///
    /// # Errors
    ///
    /// When the server refuses it or can't be used.
    pub async fn uploads(&self, prefix: &str) -> Result<UploadList, Error> {
        let query = &[("uploads", ""), ("prefix", prefix)];
        let answer = self.send(Call { query, limit: MAX_TEXT, ..Call::default() }).await?;
        let body: UploadsBody = parse(&answer.body)?;
        let upload = |upload: UploadBody| {
            let started = parse_time(&upload.initiated)?;
            Ok(ListedUpload { name: upload.key, id: upload.upload_id, started })
        };
        let uploads: Vec<_> = body.upload.into_iter().map(upload).collect::<Result<_, _>>()?;
        if uploads.iter().any(|upload| !upload.name.starts_with(prefix)) {
            return Err(not_asked_for());
        }
        Ok(UploadList { uploads, has_more: body.is_truncated })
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

fn not_asked_for() -> Error {
    Error::Unavailable("the server lists something else than it was asked for".to_owned())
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
