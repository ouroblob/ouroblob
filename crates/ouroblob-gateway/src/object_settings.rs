use hyper::header::LAST_MODIFIED;

use crate::Store;
use crate::answer;
use crate::answer::Answer;
use crate::bucket_settings::access_control;
use crate::encoding::Query;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::object_headers;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::sum::Sum;
use crate::unsupported;
use crate::xml::Xml;

/// The query parameters that ask for something of an object, but not for its data.
const SETTINGS: [&str; 8] =
    ["acl", "attributes", "legal-hold", "restore", "retention", "select", "tagging", "torrent"];

/// Returns the setting that a request is about, if it is about one.
pub(crate) fn find(query: &Query) -> Option<&'static str> {
    SETTINGS.into_iter().find(|setting| query.has(setting))
}

impl<S: Store> Gateway<S> {
    /// Says what is known about an object, or what S3 says of one that has no such setting.
    pub(crate) async fn get_object_setting(
        &self,
        bucket: &str,
        name: &str,
        setting: &str,
        call: &Call<'_>,
    ) -> Result<Answer, S3Error> {
        unsupported::check_version(call.query)?;
        let object = self.store.object_head(bucket, name).await?;
        match setting {
            "acl" => Ok(answer::xml(access_control())),
            "tagging" => Ok(answer::xml(Xml::document("Tagging", |xml| xml.element("TagSet", |_| {})))),
            "attributes" => {
                let wanted = call.headers.get_all("x-amz-object-attributes").iter();
                let wanted = wanted.filter_map(|names| names.to_str().ok()).collect::<Vec<_>>().join(",");
                let is_wanted = |name| wanted.split(',').any(|found| found.trim() == name);
                let mut answer = answer::xml(Xml::document("GetObjectAttributesResponse", |xml| {
                    if is_wanted("ETag") {
                        xml.text("ETag", &object.etag);
                    }
                    if is_wanted("Checksum")
                        && let Some(sum) = object.checksum.as_deref().and_then(Sum::parse)
                    {
                        xml.element("Checksum", |xml| sum.write_xml(xml));
                    }
                    if is_wanted("StorageClass") {
                        xml.text("StorageClass", "STANDARD");
                    }
                    if is_wanted("ObjectSize") {
                        xml.text("ObjectSize", object.size);
                    }
                }));
                answer.headers_mut().insert(LAST_MODIFIED, object_headers::http_date(object.modified));
                Ok(answer)
            }
            "legal-hold" | "retention" => {
                Err(S3Error::new(Code::InvalidRequest, "The bucket has no object lock configuration."))
            }
            _ => Err(S3Error::not_implemented(&format!("The query parameter {setting}"))),
        }
    }
}

#[cfg(test)]
#[path = "tests/object_settings.rs"]
mod tests;
