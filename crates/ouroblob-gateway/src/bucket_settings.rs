use hyper::Method;
use hyper::StatusCode;

use crate::answer;
use crate::answer::Answer;
use crate::buckets::OWNER;
use crate::buckets::owner;
use crate::encoding::Query;
use crate::gateway::Call;
use crate::s3_error::Code;
use crate::s3_error::S3Error;
use crate::unsupported;
use crate::xml::Xml;

/// The query parameters that ask for something of a bucket that it can't have.
const SETTINGS: [&str; 22] = [
    "accelerate",
    "acl",
    "analytics",
    "cors",
    "encryption",
    "intelligent-tiering",
    "inventory",
    "lifecycle",
    "location",
    "logging",
    "metrics",
    "notification",
    "object-lock",
    "ownershipControls",
    "policy",
    "policyStatus",
    "publicAccessBlock",
    "replication",
    "requestPayment",
    "tagging",
    "versioning",
    "website",
];

/// Returns the setting that a request is about, if it is about one.
pub(crate) fn find(query: &Query) -> Option<&'static str> {
    SETTINGS.into_iter().find(|setting| query.has(setting))
}

/// Answers a request about a setting of a bucket that is there: what S3 says of one
/// that nobody has configured.
pub(crate) fn answer(setting: &str, call: &Call<'_>) -> Result<Answer, S3Error> {
    match *call.method {
        Method::GET => get(setting, call.region),
        Method::PUT if setting == "acl" => unsupported::put_access_control(call.headers),
        // It has none
        Method::DELETE if get(setting, "").is_err_and(|error| error.code != Code::NotImplemented) => {
            Ok(answer::empty(StatusCode::NO_CONTENT))
        }
        _ => Err(not_implemented(setting)),
    }
}

fn get(setting: &str, region: &str) -> Result<Answer, S3Error> {
    let document = match setting {
        "accelerate" => Xml::document("AccelerateConfiguration", |_| {}),
        "acl" => access_control(),
        "location" => {
            // This one has no name
            let region = if region == "us-east-1" { "" } else { region };
            Xml::text_document("LocationConstraint", region)
        }
        "logging" => Xml::document("BucketLoggingStatus", |_| {}),
        "notification" => Xml::document("NotificationConfiguration", |_| {}),
        "ownershipControls" => Xml::document("OwnershipControls", |xml| {
            xml.element("Rule", |xml| xml.text("ObjectOwnership", "BucketOwnerEnforced"));
        }),
        "requestPayment" => {
            Xml::document("RequestPaymentConfiguration", |xml| xml.text("Payer", "BucketOwner"))
        }
        "versioning" => Xml::document("VersioningConfiguration", |_| {}),
        _ => {
            let code = match setting {
                "cors" => Code::NoSuchCORSConfiguration,
                "encryption" => Code::ServerSideEncryptionConfigurationNotFoundError,
                "lifecycle" => Code::NoSuchLifecycleConfiguration,
                "object-lock" => Code::ObjectLockConfigurationNotFoundError,
                "policy" | "policyStatus" => Code::NoSuchBucketPolicy,
                "publicAccessBlock" => Code::NoSuchPublicAccessBlockConfiguration,
                "replication" => Code::ReplicationConfigurationNotFoundError,
                "tagging" => Code::NoSuchTagSet,
                "website" => Code::NoSuchWebsiteConfiguration,
                _ => return Err(not_implemented(setting)),
            };
            return Err(S3Error::new(code, "The bucket has no such configuration."));
        }
    };
    Ok(answer::xml(document))
}

/// Says that the owner has full control, of a bucket or an object.
pub(crate) fn access_control() -> String {
    Xml::document("AccessControlPolicy", |xml| {
        owner(xml);
        xml.element("AccessControlList", |xml| {
            xml.element("Grant", |xml| {
                let user =
                    "xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\"";
                xml.element_with("Grantee", user, |xml| {
                    xml.text("ID", OWNER);
                    xml.text("DisplayName", OWNER);
                });
                xml.text("Permission", "FULL_CONTROL");
            });
        });
    })
}

fn not_implemented(setting: &str) -> S3Error {
    S3Error::not_implemented(&format!("The configuration of {setting}"))
}

#[cfg(test)]
#[path = "tests/bucket_settings.rs"]
mod tests;
