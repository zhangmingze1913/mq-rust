//! Compile the RocketMQ 5.x gRPC contract used by the proxy.
//!
//! The proto is a copy of `crates/mq-broker/proto/messaging_min.proto`; keeping a
//! per-crate copy lets the proxy build and evolve its surface independently.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_protos(&["proto/messaging_min.proto"], &["proto"])?;
    Ok(())
}
