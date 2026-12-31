//! What browsers may do from pages of other origins, by the rules of a bucket.

use hyper::HeaderMap;
use hyper::Method;
use hyper::StatusCode;
use hyper::header::ACCESS_CONTROL_ALLOW_CREDENTIALS;
use hyper::header::ACCESS_CONTROL_ALLOW_HEADERS;
use hyper::header::ACCESS_CONTROL_ALLOW_METHODS;
use hyper::header::ACCESS_CONTROL_ALLOW_ORIGIN;
use hyper::header::ACCESS_CONTROL_EXPOSE_HEADERS;
use hyper::header::ACCESS_CONTROL_MAX_AGE;
use hyper::header::ACCESS_CONTROL_REQUEST_HEADERS;
use hyper::header::ACCESS_CONTROL_REQUEST_METHOD;
use hyper::header::HeaderValue;
use hyper::header::ORIGIN;
use hyper::header::VARY;
use ouroblob::objects::BucketChange;
use ouroblob::objects::CorsRule;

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

    /// Tells a browser whether it may send a request from a page of another origin. It asks
    /// that before, and without a signature.
    pub(crate) async fn preflight(&self, bucket: &str, headers: &HeaderMap) -> Result<Answer, S3Error> {
        let missing = |name: &str| {
            S3Error::new(Code::BadRequest, format!("The request needs the header {name} for this method."))
        };
        let origin = headers.get(ORIGIN).ok_or_else(|| missing("Origin"))?;
        let method = headers.get(ACCESS_CONTROL_REQUEST_METHOD);
        let method = method.ok_or_else(|| missing("Access-Control-Request-Method"))?;
        let method = method.to_str().unwrap_or_default();
        let wanted = headers.get_all(ACCESS_CONTROL_REQUEST_HEADERS);
        // Text that can't be read fits no rule
        let wanted = wanted.iter().flat_map(|names| names.to_str().unwrap_or("?").split(','));
        let wanted: Vec<_> =
            wanted.map(|name| name.trim().to_ascii_lowercase()).filter(|name| !name.is_empty()).collect();
        let rules = self.store.bucket_get(bucket).await?.cors;
        let mut answer = answer::empty(StatusCode::OK);
        if !allow(&rules, origin, method, &wanted, answer.headers_mut()) {
            let message = "No rule of the bucket allows this request from this origin.";
            return Err(S3Error::new(Code::AccessForbidden, message));
        }
        Ok(answer)
    }
}

/// Lets a page of this origin read the answer to a request, if a rule allows the request.
/// `wanted` are the headers that a browser asks for before it, in lower case.
pub(crate) fn allow(
    rules: &[CorsRule],
    origin: &HeaderValue,
    method: &str,
    wanted: &[String],
    answer: &mut HeaderMap,
) -> bool {
    let fits = |pattern: &str, text: &str| match pattern.split_once('*') {
        None => pattern == text,
        Some((start, end)) => {
            text.len() >= start.len() + end.len() && text.starts_with(start) && text.ends_with(end)
        }
    };
    let from = origin.to_str().unwrap_or_default();
    let rule = rules.iter().find_map(|rule| {
        let pattern = rule.origins.iter().find(|pattern| fits(pattern, from))?;
        let mut wanted = wanted.iter();
        let may =
            |name: &String| rule.headers.iter().any(|pattern| fits(&pattern.to_ascii_lowercase(), name));
        (rule.methods.iter().any(|allowed| allowed == method) && wanted.all(may)).then_some((rule, pattern))
    });
    let Some((rule, pattern)) = rule else { return false };
    if pattern == "*" {
        answer.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
    } else {
        answer.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
        answer.insert(ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
    }
    let max_age = rule.max_age.map(|age| age.to_string()).unwrap_or_default();
    for (name, value) in [
        (ACCESS_CONTROL_ALLOW_METHODS, rule.methods.join(", ")),
        (ACCESS_CONTROL_ALLOW_HEADERS, wanted.join(", ")),
        (ACCESS_CONTROL_EXPOSE_HEADERS, rule.exposed.join(", ")),
        (ACCESS_CONTROL_MAX_AGE, max_age),
    ] {
        if let Some(value) = HeaderValue::try_from(value).ok().filter(|value| !value.is_empty()) {
            answer.insert(name, value);
        }
    }
    let vary = "Origin, Access-Control-Request-Headers, Access-Control-Request-Method";
    answer.insert(VARY, HeaderValue::from_static(vary));
    true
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

#[cfg(test)]
#[path = "tests/cors.rs"]
mod tests;
