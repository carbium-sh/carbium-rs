//! Writes src/quotes_pb.rs (the messages and the client) and tests/common/quotes_pb.rs (the messages and the server the
//! tests plant) from spec/quotes.proto. Usage, from the crate's root:
//! cargo run --locked --manifest-path scripts/gen-quotes/Cargo.toml, then cargo fmt.
use std::error::Error;
use std::fs;
use std::path::Path;

fn main() -> Result<(), Box<dyn Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    let set = config.load_fds(&[root.join("spec/quotes.proto")], &[root.join("spec")])?;
    for (file, server) in [
        ("src/quotes_pb.rs", false),
        ("tests/common/quotes_pb.rs", true),
    ] {
        let out = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/out");
        fs::create_dir_all(&out)?;
        tonic_prost_build::configure()
            .build_client(!server)
            .build_server(server)
            .build_transport(false)
            .out_dir(&out)
            .compile_fds(set.clone())?;
        fs::rename(out.join("carbium.quotes.v1.rs"), root.join(file))?;
    }
    Ok(())
}
