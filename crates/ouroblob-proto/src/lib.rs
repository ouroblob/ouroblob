//! The protocol between a node of ouroblob and its clients: see
//! `proto/ouroblob.proto`.

mod requests;

pub use requests::Requests;

grpc_compio::include_proto!("ouroblob.v1");

/// What nodes do for the program that moves and repairs data: see
/// `proto/replica.proto`.
pub mod replica {
    grpc_compio::include_proto!("ouroblob.replica.v1");
}

/// The most data that a chunk can have.
pub const MAX_CHUNK: usize = 8 << 20;

/// What a server and a client must accept as one message: a whole chunk, with
/// its owner.
pub const MAX_MESSAGE: usize = MAX_CHUNK + (64 << 10);

/// The largest frame of HTTP/2 that both ask for. With the 16 KiB of the default, large
/// messages take many more steps. Larger ones make others wait longer.
pub const MAX_FRAME: u32 = 256 << 10;

/// The most data that a request of `Exchange` can have, or ask for.
pub const MAX_SMALL: usize = 64 << 10;

/// About the most bytes that one message of `Exchange` has. Whoever sends one takes what is
/// waiting until it has so many, and never waits for more.
pub const MAX_BATCH: usize = 256 << 10;

/// The most requests in one message of `Exchange`. A client has fewer open, and cancels as many at
/// most.
pub const MAX_REQUESTS: usize = 1024;

/// How much a client may have open in a stream of `Exchange` until the node says something else: of
/// writes, and as much again of reads.
pub const FIRST_LIMITS: Limits = Limits { requests: 256, bytes: 8 << 20 };
