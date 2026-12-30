use hyper::Method;
use hyper::Request;
use hyper::Response;
use hyper::StatusCode;
use hyper::body::Incoming;

use crate::Store;
use crate::body::Body;

/// Where anyone can ask if the server runs. No bucket can have this name.
const HEALTHY: &str = "/-/healthy";

/// Answers the requests of one thread.
pub(crate) struct Gateway<S> {
    _store: S,
}

impl<S: Store> Gateway<S> {
    pub(crate) fn new(store: S) -> Self {
        Self { _store: store }
    }

    pub(crate) async fn answer(&self, request: Request<Incoming>) -> Response<Body> {
        if request.uri().path() == HEALTHY && request.method() == Method::GET {
            return Response::new("ok\n".to_owned().into());
        }
        let mut response = Response::new(Body::default());
        *response.status_mut() = StatusCode::NOT_IMPLEMENTED;
        response
    }
}
