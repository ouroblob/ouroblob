use crate::Part;
use crate::Store;
use crate::Upload;
use crate::answer;
use crate::answer::Answer;
use crate::buckets::OWNER;
use crate::buckets::owner;
use crate::checksum::Sum;
use crate::encoding::Query;
use crate::encoding::iso8601;
use crate::gateway::Gateway;
use crate::list::ListOptions;
use crate::list::parse_limit;
use crate::s3_error::S3Error;
use crate::xml::Xml;

impl<S: Store> Gateway<S> {
    /// Lists the uploads of a bucket that aren't complete.
    pub(crate) async fn list_uploads(&self, bucket: &str, query: &Query) -> Result<Answer, S3Error> {
        let options = ListOptions::parse(query, "max-uploads")?;
        if options.delimiter.is_some() {
            return Err(S3Error::not_implemented("A list of uploads with a delimiter"));
        }
        let (prefix, limit) = (options.prefix, options.limit);
        let get = |name| query.get(name).filter(|marker| !marker.is_empty());
        let after = get("key-marker").map(|name| (name, get("upload-id-marker")));
        let list = self.store.upload_list(bucket, prefix, after, limit).await?;
        let next = list.uploads.last().filter(|_| list.more);
        Ok(answer::xml(Xml::document("ListMultipartUploadsResult", |xml| {
            xml.text("Bucket", bucket);
            options.write("MaxUploads", xml);
            let (name, id) = after.unwrap_or_default();
            xml.text("KeyMarker", options.encode(name));
            xml.text("UploadIdMarker", id.unwrap_or_default());
            xml.text("IsTruncated", next.is_some());
            if let Some(next) = next {
                xml.text("NextKeyMarker", options.encode(&next.name));
                xml.text("NextUploadIdMarker", &next.id);
            }
            for upload in &list.uploads {
                xml.element("Upload", |xml| {
                    xml.text("Key", options.encode(&upload.name));
                    xml.text("UploadId", &upload.id);
                    xml.text("Initiated", iso8601(upload.created));
                    write_who(xml);
                });
            }
        })))
    }

    /// Lists the parts of an upload.
    pub(crate) async fn list_parts(&self, upload: &Upload, query: &Query) -> Result<Answer, S3Error> {
        let limit = parse_limit(query, "max-parts")?;
        let marker = query.get("part-number-marker").unwrap_or("0");
        let wrong = |_| S3Error::invalid_argument("The part-number-marker must be a number.");
        let after = marker.parse().map_err(wrong)?;
        let list = self.store.part_list(upload, after, limit).await?;
        let sum = |part: &Part| part.checksum.as_deref().and_then(Sum::parse);
        let next = list.parts.last().filter(|_| list.more);
        Ok(answer::xml(Xml::document("ListPartsResult", |xml| {
            xml.text("Bucket", &upload.bucket);
            xml.text("Key", &upload.name);
            xml.text("UploadId", &upload.id);
            write_who(xml);
            if let Some(sum) = list.parts.first().and_then(sum) {
                xml.text("ChecksumAlgorithm", sum.algorithm.name());
            }
            xml.text("PartNumberMarker", after);
            xml.text("MaxParts", limit);
            xml.text("IsTruncated", next.is_some());
            if let Some(next) = next {
                xml.text("NextPartNumberMarker", next.number);
            }
            for part in &list.parts {
                xml.element("Part", |xml| {
                    xml.text("PartNumber", part.number);
                    xml.text("LastModified", iso8601(part.modified));
                    xml.text("ETag", format_args!("\"{}\"", part.etag));
                    xml.text("Size", part.size);
                    if let Some(sum) = sum(part) {
                        sum.write_value(xml);
                    }
                });
            }
        })))
    }
}

/// Writes who made an upload, and how it will be stored.
fn write_who(xml: &mut Xml) {
    xml.element("Initiator", |xml| {
        xml.text("ID", OWNER);
        xml.text("DisplayName", OWNER);
    });
    owner(xml);
    xml.text("StorageClass", "STANDARD");
}

#[cfg(test)]
#[path = "tests/upload_lists.rs"]
mod tests;
