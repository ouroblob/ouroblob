//! What browsers may do from pages of other origins, by the rules of a bucket.

use hyper::Method;
use hyper::StatusCode;
use hyper::header::HeaderValue;
use ouroblob_sdk::BucketChange;
use ouroblob_sdk::CorsRule;

use crate::Bucket;
use crate::Store;
use crate::answer;
use crate::answer::Answer;
use crate::answer::Code;
use crate::answer::S3Error;
use crate::gateway::Call;
use crate::gateway::Gateway;
use crate::xml;
use crate::xml::CorsConfiguration;
use crate::xml::Xml;
use crate::xml::malformed;

/// The most rules of a bucket.
const MAX_RULES: usize = 100;
/// The methods that a rule can have.
const METHODS: [&str; 5] = ["GET", "PUT", "POST", "DELETE", "HEAD"];

impl<S: Store> Gateway<S> {
    /// Shows or changes the rules of a bucket.
    pub(crate) async fn configure_cors(&self, bucket: Bucket, call: Call<'_>) -> Result<Answer, S3Error> {
        let (rules, status) = match *call.method {
            Method::GET if bucket.cors.is_empty() => {
                let message = "The bucket has no such configuration.";
                return Err(S3Error::new(Code::NoSuchCORSConfiguration, message));
            }
            Method::GET => {
                return Ok(answer::xml(Xml::document("CORSConfiguration", |xml| {
                    for rule in &bucket.cors {
                        xml.element("CORSRule", |xml| {
                            rule.id.iter().for_each(|id| xml.text("ID", id));
                            rule.origins.iter().for_each(|origin| xml.text("AllowedOrigin", origin));
                            rule.methods.iter().for_each(|method| xml.text("AllowedMethod", method));
                            rule.headers.iter().for_each(|header| xml.text("AllowedHeader", header));
                            rule.exposed.iter().for_each(|header| xml.text("ExposeHeader", header));
                            rule.max_age.iter().for_each(|age| xml.text("MaxAgeSeconds", age));
                        });
                    }
                })));
            }
            Method::PUT => {
                let CorsConfiguration { rules } = xml::read_settings(call.payload).await?;
                let rules: Vec<_> = rules.into_iter().map(CorsRule::from).collect();
                check_rules(&rules)?;
                (rules, StatusCode::OK)
            }
            Method::DELETE => (Vec::new(), StatusCode::NO_CONTENT),
            _ => return Err(S3Error::new(Code::MethodNotAllowed, "This method is not allowed for this.")),
        };
        self.store.bucket_configure(&bucket.name, BucketChange::Cors(rules)).await?;
        Ok(answer::empty(status))
    }
}

fn check_rules(rules: &[CorsRule]) -> Result<(), S3Error> {
    let is_empty = |rule: &CorsRule| rule.origins.is_empty() || rule.methods.is_empty();
    if rules.is_empty() || rules.len() > MAX_RULES || rules.iter().any(is_empty) {
        return Err(malformed("There must be 1 to 100 rules, each with an origin and a method."));
    }
    for rule in rules {
        let wrong = |what: &str| Err(S3Error::new(Code::InvalidRequest, what.to_owned()));
        if let Some(method) = rule.methods.iter().find(|method| !METHODS.contains(&method.as_str())) {
            return wrong(&format!("A rule can't have the method {method}."));
        }
        if rule.id.as_ref().is_some_and(|id| id.chars().count() > 255) {
            return wrong("The ID of a rule can have up to 255 characters.");
        }
        let mut patterns = rule.origins.iter().chain(&rule.headers);
        if let Some(pattern) = patterns.find(|pattern| pattern.matches('*').count() > 1) {
            return wrong(&format!("{pattern} has more than one *."));
        }
        if rule.exposed.iter().any(|name| name.contains('*')) {
            return wrong("An ExposeHeader can't have a *.");
        }
        let mut all = rule.origins.iter().chain(&rule.headers).chain(&rule.exposed);
        if all.any(|text| text.is_empty() || HeaderValue::from_str(text).is_err()) {
            return wrong("An origin or a header of a rule is empty, or no header can have it.");
        }
    }
    Ok(())
}
