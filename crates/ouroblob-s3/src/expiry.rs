//! When objects and uploads of a bucket are deleted: what S3 calls its lifecycle.

use std::collections::BTreeSet;

use hyper::Method;
use hyper::StatusCode;
use ouroblob::objects::BucketChange;
use ouroblob::objects::ExpiryRule;
use ouroblob::objects::Headers;
use uuid::Uuid;

use crate::Bucket;
use crate::Store;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::gateway::check_name;
use crate::object_write::check_tags;
use crate::xml;
use crate::xml::Filter;
use crate::xml::LifecycleConfiguration;
use crate::xml::LifecycleRule;
use crate::xml::Tag;
use crate::xml::Xml;
use crate::xml::malformed;

/// The most rules of a bucket.
const MAX_RULES: usize = 1000;
/// The most characters of the ID of a rule.
const MAX_ID: usize = 255;

impl<S: Store> Gateway<S> {
    /// Shows or changes the rules of a bucket.
    pub(crate) async fn configure_expiry(&self, bucket: Bucket, call: Call<'_>) -> Result<Answer, S3Error> {
        let (rules, status) = match *call.method {
            Method::GET if bucket.expiry.is_empty() => {
                let message = "The bucket has no such configuration.";
                return Err(S3Error::new(Code::NoSuchLifecycleConfiguration, message));
            }
            Method::GET => {
                return Ok(answer::xml(Xml::document("LifecycleConfiguration", |xml| {
                    bucket.expiry.iter().for_each(|rule| write_rule(rule, xml));
                })));
            }
            Method::PUT => {
                let LifecycleConfiguration { rules } = xml::read_settings(call.payload).await?;
                if rules.is_empty() || rules.len() > MAX_RULES {
                    return Err(malformed("There must be 1 to 1000 rules."));
                }
                let rules: Vec<_> = rules.into_iter().map(read_rule).collect::<Result<_, _>>()?;
                let mut ids = BTreeSet::new();
                if let Some(rule) = rules.iter().find(|rule| !ids.insert(&rule.id)) {
                    let message = format!("Two rules have the ID {}.", rule.id);
                    return Err(S3Error::invalid_argument(message));
                }
                (rules, StatusCode::OK)
            }
            Method::DELETE => (Vec::new(), StatusCode::NO_CONTENT),
            _ => return Err(S3Error::new(Code::MethodNotAllowed, "This method is not allowed for this.")),
        };
        self.store.bucket_configure(&bucket.name, BucketChange::Expiry(rules)).await?;
        Ok(answer::empty(status))
    }
}

/// Checks a rule. One that asks for more than what is there is refused, as nobody would do
/// the rest.
fn read_rule(rule: LifecycleRule) -> Result<ExpiryRule, S3Error> {
    let is_enabled = match rule.status.as_str() {
        "Enabled" => true,
        "Disabled" => false,
        _ => return Err(malformed("The Status of a rule must be Enabled or Disabled.")),
    };
    let id = rule.id.filter(|id| !id.is_empty()).unwrap_or_else(|| Uuid::new_v4().to_string());
    if id.chars().count() > MAX_ID {
        return Err(S3Error::invalid_argument("The ID of a rule can have up to 255 characters."));
    }
    if !(rule.transitions.is_empty() && rule.old_transitions.is_empty()) {
        return Err(S3Error::not_implemented("Moving objects to another storage class"));
    }
    if !rule.old_expirations.is_empty() {
        return Err(S3Error::not_implemented("Deleting old versions"));
    }

    // What the rule is about
    let has_filter = rule.filter.is_some();
    let (prefix, tags, larger_than, smaller_than) = match (rule.prefix, rule.filter) {
        (Some(prefix), None) => (prefix, Vec::new(), None, None),
        (None, Some(filter)) => {
            let Filter { prefix, tag, larger_than, smaller_than, and } = filter;
            let given = [
                prefix.is_some(),
                tag.is_some(),
                larger_than.is_some(),
                smaller_than.is_some(),
                and.is_some(),
            ];
            if given.into_iter().filter(|is_given| *is_given).count() > 1 {
                return Err(malformed("A Filter with more than one condition needs an And."));
            }
            match and {
                Some(and) => (and.prefix.unwrap_or_default(), and.tags, and.larger_than, and.smaller_than),
                None => (prefix.unwrap_or_default(), tag.into_iter().collect(), larger_than, smaller_than),
            }
        }
        _ => return Err(malformed("A rule must have a Filter or a Prefix, and not both.")),
    };
    check_name(&prefix)?;
    let tags = check_tags(tags.into_iter().map(|Tag { key, value }| (key, value)))?;
    let invalid = |message: &'static str| S3Error::new(Code::InvalidRequest, message);
    if let (Some(larger), Some(smaller)) = (larger_than, smaller_than)
        && smaller <= larger
    {
        return Err(invalid("ObjectSizeLessThan must be more than ObjectSizeGreaterThan."));
    }

    // What it does
    let object_days = match rule.expiration {
        None => None,
        Some(expiration) if expiration.date.is_some() => {
            return Err(S3Error::not_implemented("Deleting objects at a date"));
        }
        Some(expiration) if expiration.delete_marker.is_some() => {
            return Err(S3Error::not_implemented("Deleting markers of deleted objects"));
        }
        Some(expiration) => Some(expiration.days.ok_or_else(|| malformed("An Expiration must have Days."))?),
    };
    let upload_days = rule.abort.map(|abort| abort.days);
    if object_days.is_none() && upload_days.is_none() {
        return Err(invalid("A rule must have an Expiration or an AbortIncompleteMultipartUpload."));
    }
    if object_days == Some(0) || upload_days == Some(0) {
        return Err(S3Error::invalid_argument("The number of days must be positive."));
    }
    if upload_days.is_some() && !(tags.is_empty() && larger_than.is_none() && smaller_than.is_none()) {
        return Err(invalid("An upload has no tags and no size, so a rule for uploads can't ask for them."));
    }
    Ok(ExpiryRule {
        id,
        is_enabled,
        prefix,
        tags,
        larger_than,
        smaller_than,
        object_days,
        upload_days,
        has_filter,
    })
}

/// Writes a rule as the user has given it.
fn write_rule(rule: &ExpiryRule, xml: &mut Xml) {
    let write_tags = |tags: &Headers, xml: &mut Xml| {
        for (key, value) in tags {
            xml.element("Tag", |xml| {
                xml.text("Key", key);
                xml.text("Value", value);
            });
        }
    };
    let sizes = [("ObjectSizeGreaterThan", rule.larger_than), ("ObjectSizeLessThan", rule.smaller_than)];
    let conditions = usize::from(!rule.prefix.is_empty())
        + rule.tags.len()
        + sizes.iter().filter(|(_, size)| size.is_some()).count();
    let write_filter = |xml: &mut Xml| {
        // One without a condition is about everything
        if !rule.prefix.is_empty() || conditions == 0 {
            xml.text("Prefix", &rule.prefix);
        }
        write_tags(&rule.tags, xml);
        for (name, size) in sizes {
            size.iter().for_each(|size| xml.text(name, size));
        }
    };
    xml.element("Rule", |xml| {
        xml.text("ID", &rule.id);
        match (rule.has_filter, conditions) {
            (false, _) => xml.text("Prefix", &rule.prefix),
            (true, 0 | 1) => xml.element("Filter", write_filter),
            (true, _) => xml.element("Filter", |xml| xml.element("And", write_filter)),
        }
        xml.text("Status", if rule.is_enabled { "Enabled" } else { "Disabled" });
        if let Some(days) = rule.object_days {
            xml.element("Expiration", |xml| xml.text("Days", days));
        }
        if let Some(days) = rule.upload_days {
            xml.element("AbortIncompleteMultipartUpload", |xml| xml.text("DaysAfterInitiation", days));
        }
    });
}

#[cfg(test)]
#[path = "tests/expiry.rs"]
mod tests;
