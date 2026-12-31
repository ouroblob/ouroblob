//! Generates the messages, the client and the server from the proto file.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The data is handed on without a copy
    grpc_compio_build::configure()
        .bytes(".ouroblob")
        // It has a limit of its own
        .extern_path(".ouroblob.v1.Requests", "crate::Requests")
        .compile_protos(&["proto/ouroblob.proto", "proto/replica.proto"], &["proto"])?;
    Ok(())
}
