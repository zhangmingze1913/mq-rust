//! Compile the minimal apache.rocketmq.v2 gRPC contract.
//!
//! Requires `protoc` on PATH (apt: protobuf-compiler). Only the data-plane
//! subset in `proto/messaging_min.proto` is generated.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(&["proto/messaging_min.proto"], &["proto"])?;
    Ok(())
}
