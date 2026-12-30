use super::*;

#[test]
fn test_a_change_at_the_same_moment_is_a_conflict_and_no_failed_condition() {
    let error = |error: ouroblob_catalog::Error| {
        let error = S3Error::from(StoreError::from(ouroblob_sdk::Error::from(error)));
        (error.code.status().as_u16(), error.code)
    };
    assert_eq!(error(ouroblob_catalog::Error::Conflict), (409, Code::ConditionalRequestConflict));
    let failed = ouroblob_catalog::Error::ConditionFailed { found: Some("a".into()) };
    assert_eq!(error(failed), (412, Code::PreconditionFailed));
}

#[test]
fn test_a_new_bucket_is_no_reason_to_say_that_there_is_none() {
    let error = ouroblob_sdk::Error::BucketReplaced { bucket: "photos".into() };
    let error = S3Error::from(StoreError::from(error));
    assert_eq!((error.code.status().as_u16(), error.code), (503, Code::ServiceUnavailable));
}
