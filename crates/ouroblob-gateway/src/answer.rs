use hyper::Response;
use hyper::StatusCode;
use hyper::header::CONTENT_TYPE;
use hyper::header::HeaderValue;

use crate::body::Body;
use crate::s3_error::S3Error;
use crate::xml::Xml;

pub(crate) type Answer = Response<Body>;

/// Makes an answer without a body.
pub(crate) fn empty(status: StatusCode) -> Answer {
    let mut answer = Answer::default();
    *answer.status_mut() = status;
    answer
}

/// Makes an answer whose body is XML.
pub(crate) fn xml(document: String) -> Answer {
    let mut answer = Answer::new(document.into());
    answer.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static("application/xml"));
    answer
}

/// Tells the client why a request failed. `resource` is the path that it asked for.
pub(crate) fn error(error: &S3Error, resource: &str, request_id: &str) -> Answer {
    let mut answer = xml(error_document(error, resource, request_id));
    *answer.status_mut() = error.code.status();
    answer
}

pub(crate) fn error_document(error: &S3Error, resource: &str, request_id: &str) -> String {
    Xml::plain_document("Error", |xml| {
        xml.text("Code", format_args!("{:?}", error.code));
        xml.text("Message", &error.message);
        xml.text("Resource", resource);
        xml.text("RequestId", request_id);
    })
}
