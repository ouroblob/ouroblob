use std::borrow::Cow;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::task::ready;
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use futures_util::StreamExt;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream;
use hyper::Response;
use hyper::StatusCode;
use hyper::body::Frame;
use hyper::body::SizeHint;
use hyper::header::CONTENT_TYPE;
use hyper::header::HeaderValue;

use crate::ObjectReader;
use crate::StoreError;
use crate::xml::DECLARATION;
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

/// The codes of the errors of S3, by their names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Code {
    AccessControlListNotSupported,
    AccessDenied,
    AccessForbidden,
    AuthorizationHeaderMalformed,
    AuthorizationQueryParametersError,
    BadDigest,
    BadRequest,
    BucketAlreadyOwnedByYou,
    BucketNotEmpty,
    ConditionalRequestConflict,
    EntityTooLarge,
    EntityTooSmall,
    IncompleteBody,
    InsufficientStorage,
    InternalError,
    InvalidAccessKeyId,
    InvalidArgument,
    InvalidBucketName,
    InvalidDigest,
    InvalidPart,
    InvalidPartNumber,
    InvalidPartOrder,
    InvalidRange,
    InvalidRequest,
    InvalidStorageClass,
    InvalidTag,
    InvalidURI,
    KeyTooLongError,
    MalformedTrailerError,
    MalformedXML,
    MaxMessageLengthExceeded,
    MetadataTooLarge,
    MethodNotAllowed,
    MissingContentLength,
    NoSuchBucket,
    NoSuchBucketPolicy,
    NoSuchCORSConfiguration,
    NoSuchKey,
    NoSuchLifecycleConfiguration,
    NoSuchPublicAccessBlockConfiguration,
    NoSuchTagSet,
    NoSuchUpload,
    NoSuchVersion,
    NoSuchWebsiteConfiguration,
    NotImplemented,
    ObjectLockConfigurationNotFoundError,
    PreconditionFailed,
    ReplicationConfigurationNotFoundError,
    RequestTimeTooSkewed,
    RequestTimeout,
    ServerSideEncryptionConfigurationNotFoundError,
    ServiceUnavailable,
    SignatureDoesNotMatch,
    SlowDown,
    XAmzContentSHA256Mismatch,
}

impl Code {
    pub(crate) fn status(self) -> StatusCode {
        match self {
            Self::AccessDenied
            | Self::AccessForbidden
            | Self::InvalidAccessKeyId
            | Self::RequestTimeTooSkewed
            | Self::SignatureDoesNotMatch => StatusCode::FORBIDDEN,
            Self::NoSuchBucket
            | Self::NoSuchBucketPolicy
            | Self::NoSuchCORSConfiguration
            | Self::NoSuchKey
            | Self::NoSuchLifecycleConfiguration
            | Self::NoSuchPublicAccessBlockConfiguration
            | Self::NoSuchTagSet
            | Self::NoSuchUpload
            | Self::NoSuchVersion
            | Self::NoSuchWebsiteConfiguration
            | Self::ObjectLockConfigurationNotFoundError
            | Self::ReplicationConfigurationNotFoundError
            | Self::ServerSideEncryptionConfigurationNotFoundError => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::BucketAlreadyOwnedByYou | Self::BucketNotEmpty | Self::ConditionalRequestConflict => {
                StatusCode::CONFLICT
            }
            Self::MissingContentLength => StatusCode::LENGTH_REQUIRED,
            Self::PreconditionFailed => StatusCode::PRECONDITION_FAILED,
            Self::InvalidPartNumber | Self::InvalidRange => StatusCode::RANGE_NOT_SATISFIABLE,
            Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NotImplemented => StatusCode::NOT_IMPLEMENTED,
            Self::ServiceUnavailable | Self::SlowDown => StatusCode::SERVICE_UNAVAILABLE,
            Self::InsufficientStorage => StatusCode::INSUFFICIENT_STORAGE,
            _ => StatusCode::BAD_REQUEST,
        }
    }
}

/// Why a request fails, as the client hears it.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{code:?}: {message}")]
pub(crate) struct S3Error {
    pub(crate) code: Code,
    /// For people. It must say nothing about the inside of the server.
    pub(crate) message: Cow<'static, str>,
}

impl S3Error {
    pub(crate) fn new(code: Code, message: impl Into<Cow<'static, str>>) -> Self {
        Self { code, message: message.into() }
    }

    pub(crate) fn invalid_argument(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Code::InvalidArgument, message)
    }

    pub(crate) fn not_implemented(what: &str) -> Self {
        Self::new(Code::NotImplemented, format!("{what} is not implemented."))
    }
}

impl From<StoreError> for S3Error {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NoBucket => Self::new(Code::NoSuchBucket, "The bucket does not exist."),
            StoreError::BucketExists => {
                Self::new(Code::BucketAlreadyOwnedByYou, "You have this bucket already.")
            }
            StoreError::BucketNotEmpty => Self::new(Code::BucketNotEmpty, "The bucket is not empty."),
            StoreError::NoObject => Self::new(Code::NoSuchKey, "The key does not exist."),
            StoreError::NoUpload => {
                Self::new(Code::NoSuchUpload, "The upload does not exist, was aborted or is complete.")
            }
            StoreError::NoPart => {
                Self::new(Code::InvalidPart, "A part was not found, or its entity tag does not match.")
            }
            StoreError::OutsideRange => {
                Self::new(Code::InvalidRange, "The object has no bytes in the requested range.")
            }
            StoreError::ConditionFailed => {
                Self::new(Code::PreconditionFailed, "A precondition of the request does not hold.")
            }
            StoreError::Conflict => Self::new(
                Code::ConditionalRequestConflict,
                "Something else has changed the object at the same moment. Please try again.",
            ),
            StoreError::Busy => {
                Self::new(Code::SlowDown, "Others change the object all the time. Please try again.")
            }
            StoreError::NotUpgraded => Self::new(
                Code::NotImplemented,
                "This is not implemented before the upgrade of the cluster is finished.",
            ),
            StoreError::Overloaded => Self::new(Code::SlowDown, "Please reduce your request rate."),
            StoreError::Unavailable(source) => {
                tracing::warn!(%source, "the store is busy or away");
                Self::new(Code::ServiceUnavailable, "Please try again.")
            }
            // Clients try again by themselves after a 503, but not after this. It wouldn't help,
            // and their users should know why
            StoreError::Full => {
                tracing::warn!("the disks are full");
                Self::new(
                    Code::InsufficientStorage,
                    "There is no room for more data. Delete some, or add disks. Space comes back a while after a delete.",
                )
            }
            StoreError::Other(source) => {
                tracing::error!(%source, "the store failed");
                Self::new(Code::InternalError, "Something failed in the server. Please try again.")
            }
        }
    }
}

/// What an answer says after its headers.
pub(crate) enum Body {
    Whole(Bytes),
    /// It comes in pieces, with so many bytes left if that is known.
    Pieces(Pin<Box<dyn Stream<Item = Result<Bytes, Broken>>>>, Option<u64>),
}

/// The rest of a body can't be sent. The connection is closed then, so that the client
/// knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the rest of the object can't be read")]
pub(crate) struct Broken;

impl Body {
    /// Sends what a reader has, which is that many bytes.
    pub(crate) fn from_reader(reader: impl ObjectReader, size: u64) -> Self {
        let pieces = stream::try_unfold(reader, async |mut reader| match reader.read().await {
            Ok(data) => Ok(data.map(|data| (data, reader))),
            Err(error) => {
                let source = std::error::Error::source(&error).map(ToString::to_string);
                tracing::warn!(%error, source, "the rest of an object can't be read");
                Err(Broken)
            }
        });
        Self::Pieces(Box::pin(pieces), Some(size))
    }
}

impl Default for Body {
    fn default() -> Self {
        Self::Whole(Bytes::new())
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Self::Whole(text.into())
    }
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = Broken;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Broken>>> {
        let piece = match &mut *self {
            Self::Whole(data) => (!data.is_empty()).then(|| Ok(std::mem::take(data))),
            Self::Pieces(pieces, left) => {
                let piece = ready!(pieces.poll_next_unpin(cx));
                let length = piece.as_ref().map_or(0, |piece| piece.as_ref().map_or(0, Bytes::len));
                *left = left.map(|left| left.saturating_sub(length as u64));
                piece
            }
        };
        Poll::Ready(piece.map(|piece| piece.map(Frame::data)))
    }

    fn is_end_stream(&self) -> bool {
        self.size_hint().exact() == Some(0)
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Whole(data) => SizeHint::with_exact(data.len() as u64),
            Self::Pieces(_, left) => left.map_or_else(SizeHint::default, SizeHint::with_exact),
        }
    }
}

/// How long work may take before the answer starts without it, and how often it says
/// then that the server is still there. Clients wait for a minute, or less.
const PATIENCE: Duration = Duration::from_secs(10);

/// Work that makes a document.
type Work = Pin<Box<dyn Future<Output = Result<String, S3Error>>>>;

/// Answers with the document that `work` makes. If that takes long, the answer starts
/// with status 200 and has spaces until the work is done, and an error is in its body,
/// as S3 does it for copies.
pub(crate) async fn when_done(
    work: impl Future<Output = Result<String, S3Error>> + 'static,
    path: &str,
    request_id: &str,
) -> Result<Answer, S3Error> {
    answer_within(PATIENCE, Box::pin(work), path, request_id).await
}

async fn answer_within(
    patience: Duration,
    work: Work,
    path: &str,
    request_id: &str,
) -> Result<Answer, S3Error> {
    let work = match done_within(patience, work).await {
        Ok(result) => return result.map(xml),
        Err(work) => work,
    };
    let names = (path.to_owned(), request_id.to_owned());
    let spaces = stream::unfold(Some((work, names)), move |state| async move {
        let (work, names) = state?;
        match done_within(patience, work).await {
            Ok(result) => {
                let document = result.unwrap_or_else(|error| {
                    tracing::warn!(request_id = names.1, %error, "a request failed after its answer has started");
                    error_document(&error, &names.0, &names.1)
                });
                let rest = document.strip_prefix(DECLARATION).unwrap_or(&document);
                Some((Bytes::copy_from_slice(rest.as_bytes()), None))
            }
            Err(work) => Some((Bytes::from_static(b" "), Some((work, names)))),
        }
    });
    let mut answer = xml(String::new());
    // Nothing may come before it, not even a space
    let start = stream::once(async { Bytes::from_static(DECLARATION.as_bytes()) });
    *answer.body_mut() = Body::Pieces(Box::pin(start.chain(spaces).map(Ok)), None);
    Ok(answer)
}

/// Returns the result, or the work itself if it needs longer.
async fn done_within(patience: Duration, work: Work) -> Result<Result<String, S3Error>, Work> {
    match select(work, std::pin::pin!(compio::time::sleep(patience))).await {
        Either::Left((result, _)) => Ok(result),
        Either::Right(((), work)) => Err(work),
    }
}

#[cfg(test)]
#[path = "tests/answer.rs"]
mod tests;
