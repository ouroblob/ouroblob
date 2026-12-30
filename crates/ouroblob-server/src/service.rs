use futures_util::stream::Empty;
use grpc_compio::Request;
use grpc_compio::Response;
use grpc_compio::Status;
use grpc_compio::codec::Streaming;
use ouroblob_proto::ReadRequest;
use ouroblob_proto::ReadResponse;
use ouroblob_proto::WriteAck;
use ouroblob_proto::WriteRequest;
use ouroblob_proto::ouroblob_server::Ouroblob;

/// What a slot does for the clients that are connected to it.
#[derive(Debug)]
pub(crate) struct Service;

impl Ouroblob for Service {
    type WriteStream = Empty<Result<WriteAck, Status>>;

    async fn write(
        &self,
        _request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<Self::WriteStream>, Status> {
        Err(Status::unimplemented("this node can't write yet"))
    }

    type ReadStream = Empty<Result<ReadResponse, Status>>;

    async fn read(&self, _request: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        Err(Status::unimplemented("this node can't read yet"))
    }
}
