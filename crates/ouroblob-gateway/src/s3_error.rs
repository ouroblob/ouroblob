use std::borrow::Cow;

use hyper::StatusCode;

use crate::StoreError;

/// The codes of the errors of S3, by their names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Code {
    AccessControlListNotSupported,
    AccessDenied,
    AuthorizationHeaderMalformed,
    AuthorizationQueryParametersError,
    BadDigest,
    BucketAlreadyOwnedByYou,
    BucketNotEmpty,
    ConditionalRequestConflict,
    EntityTooLarge,
    EntityTooSmall,
    IncompleteBody,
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
    XAmzContentSHA256Mismatch,
}

impl Code {
    pub(crate) fn status(self) -> StatusCode {
        match self {
            Self::AccessDenied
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
            Self::ServiceUnavailable => StatusCode::SERVICE_UNAVAILABLE,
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
            StoreError::Unavailable(source) => {
                tracing::warn!(%source, "the store is busy or away");
                Self::new(Code::ServiceUnavailable, "Please try again.")
            }
            StoreError::Other(source) => {
                tracing::error!(%source, "the store failed");
                Self::new(Code::InternalError, "Something failed in the server. Please try again.")
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/s3_error.rs"]
mod tests;
