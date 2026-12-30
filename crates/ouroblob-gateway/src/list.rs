use std::borrow::Cow;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;

use crate::ObjectEntry;
use crate::ObjectList;
use crate::Store;
use crate::answer;
use crate::answer::Answer;
use crate::buckets::owner;
use crate::encoding::Query;
use crate::encoding::encode_path;
use crate::encoding::iso8601;
use crate::gateway::Gateway;
use crate::s3_error::S3Error;
use crate::xml::Xml;

/// The most entries of a page, and how many it has if the client doesn't say.
const MAX_ENTRIES: usize = 1000;

/// What all requests for lists have in their query.
pub(crate) struct ListOptions<'a> {
    pub(crate) prefix: &'a str,
    pub(crate) delimiter: Option<&'a str>,
    /// How many entries the client wants at most.
    pub(crate) limit: usize,
    encodes_names: bool,
}

impl<'a> ListOptions<'a> {
    /// `limit` is the name of the parameter that has it.
    pub(crate) fn parse(query: &'a Query, limit: &str) -> Result<Self, S3Error> {
        let encodes_names = match query.get("encoding-type") {
            None => false,
            Some("url") => true,
            Some(_) => return Err(S3Error::invalid_argument("The encoding-type can only be url.")),
        };
        Ok(Self {
            prefix: query.get("prefix").unwrap_or_default(),
            delimiter: query.get("delimiter").filter(|delimiter| !delimiter.is_empty()),
            limit: parse_limit(query, limit)?,
            encodes_names,
        })
    }

    /// Writes a name as the client wants it.
    pub(crate) fn encode<'b>(&self, name: &'b str) -> Cow<'b, str> {
        if self.encodes_names { encode_path(name).into() } else { name.into() }
    }

    /// Writes what the client has asked for.
    pub(crate) fn write(&self, limit: &str, xml: &mut Xml) {
        xml.text("Prefix", self.encode(self.prefix));
        if let Some(delimiter) = self.delimiter {
            xml.text("Delimiter", self.encode(delimiter));
        }
        xml.text(limit, self.limit);
        if self.encodes_names {
            xml.text("EncodingType", "url");
        }
    }

    fn write_object(&self, object: &ObjectEntry, xml: &mut Xml) {
        xml.text("Key", self.encode(&object.name));
        xml.text("LastModified", iso8601(object.modified));
        xml.text("ETag", format_args!("\"{}\"", object.etag));
        xml.text("Size", object.size);
    }

    fn write_prefixes(&self, list: &ObjectList, xml: &mut Xml) {
        for prefix in &list.prefixes {
            xml.element("CommonPrefixes", |xml| xml.text("Prefix", self.encode(prefix)));
        }
    }
}

/// Reads how many entries a page may have.
pub(crate) fn parse_limit(query: &Query, name: &str) -> Result<usize, S3Error> {
    let Some(limit) = query.get(name) else { return Ok(MAX_ENTRIES) };
    // More than fits into an `i32` is wrong for S3 too
    let limit = limit.parse::<i32>().ok().and_then(|limit| usize::try_from(limit).ok());
    let wrong = || S3Error::invalid_argument(format!("{name} must be a number, and not negative."));
    Ok(limit.ok_or_else(wrong)?.min(MAX_ENTRIES))
}

impl<S: Store> Gateway<S> {
    /// Lists the objects of a bucket, as the old or the new version of the request wants.
    pub(crate) async fn list_objects(&self, bucket: &str, query: &Query) -> Result<Answer, S3Error> {
        let options = ListOptions::parse(query, "max-keys")?;
        let is_new = query.get("list-type") == Some("2");
        let token = query.get("continuation-token").filter(|_| is_new);
        let start_after = match token {
            Some(token) => Some(Cow::from(decode_token(token)?)),
            None => query.get(if is_new { "start-after" } else { "marker" }).map(Cow::from),
        };
        let list = self.list_page(bucket, &options, start_after.as_deref()).await?;
        let has_owner = !is_new || query.get("fetch-owner") == Some("true");
        Ok(answer::xml(Xml::document("ListBucketResult", |xml| {
            xml.text("Name", bucket);
            options.write("MaxKeys", xml);
            xml.text("IsTruncated", list.next.is_some());
            if is_new {
                xml.text("KeyCount", list.objects.len() + list.prefixes.len());
                if let Some(token) = token {
                    xml.text("ContinuationToken", token);
                }
                if let Some(start_after) = query.get("start-after") {
                    xml.text("StartAfter", options.encode(start_after));
                }
                if let Some(next) = &list.next {
                    xml.text("NextContinuationToken", BASE64_STANDARD.encode(next));
                }
            } else {
                xml.text("Marker", options.encode(query.get("marker").unwrap_or_default()));
                if let Some(next) = &list.next {
                    xml.text("NextMarker", options.encode(next));
                }
            }
            for object in &list.objects {
                xml.element("Contents", |xml| {
                    options.write_object(object, xml);
                    if has_owner {
                        owner(xml);
                    }
                    xml.text("StorageClass", "STANDARD");
                });
            }
            options.write_prefixes(&list, xml);
        })))
    }

    /// Lists the versions of the objects of a bucket: each object has one, which is `null`.
    pub(crate) async fn list_versions(&self, bucket: &str, query: &Query) -> Result<Answer, S3Error> {
        let options = ListOptions::parse(query, "max-keys")?;
        let marker = query.get("key-marker").unwrap_or_default();
        let list = self.list_page(bucket, &options, Some(marker)).await?;
        Ok(answer::xml(Xml::document("ListVersionsResult", |xml| {
            xml.text("Name", bucket);
            options.write("MaxKeys", xml);
            xml.text("KeyMarker", options.encode(marker));
            xml.text("VersionIdMarker", query.get("version-id-marker").unwrap_or_default());
            xml.text("IsTruncated", list.next.is_some());
            if let Some(next) = &list.next {
                xml.text("NextKeyMarker", options.encode(next));
                xml.text("NextVersionIdMarker", "null");
            }
            for object in &list.objects {
                xml.element("Version", |xml| {
                    options.write_object(object, xml);
                    xml.text("VersionId", "null");
                    xml.text("IsLatest", true);
                    owner(xml);
                    xml.text("StorageClass", "STANDARD");
                });
            }
            options.write_prefixes(&list, xml);
        })))
    }

    async fn list_page(
        &self,
        bucket: &str,
        options: &ListOptions<'_>,
        start_after: Option<&str>,
    ) -> Result<ObjectList, S3Error> {
        let ListOptions { prefix, delimiter, limit, .. } = *options;
        if limit == 0 {
            self.store.bucket_get(bucket).await?;
            return Ok(ObjectList::default());
        }
        Ok(self.store.object_list(bucket, prefix, delimiter, start_after, limit).await?)
    }
}

/// Reads where a page starts from a token that another page gave.
fn decode_token(token: &str) -> Result<String, S3Error> {
    let start_after = BASE64_STANDARD.decode(token).ok().and_then(|token| String::from_utf8(token).ok());
    start_after.ok_or_else(|| S3Error::invalid_argument("The continuation token is not valid."))
}

#[cfg(test)]
#[path = "tests/list.rs"]
mod tests;
