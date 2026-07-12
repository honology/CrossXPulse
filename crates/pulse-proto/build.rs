fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../../proto/pulse/v1/query.proto");
    // protox compiles the proto in pure Rust — no system protoc needed
    // (global constraint: Windows dev machine, no protoc install).
    let fds = protox::compile(["../../proto/pulse/v1/query.proto"], ["../../proto"])?;
    tonic_prost_build::configure().compile_fds(fds)?;
    Ok(())
}
