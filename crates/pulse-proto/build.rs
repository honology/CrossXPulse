fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../../proto/pulse/v1/query.proto");
    println!("cargo:rerun-if-changed=../../proto/pulse/v1/admin.proto");
    println!("cargo:rerun-if-changed=../../proto/prometheus/remote.proto");
    // protox compiles the protos in pure Rust — no system protoc needed
    // (global constraint: Windows dev machine, no protoc install).
    let fds = protox::compile(
        [
            "../../proto/pulse/v1/query.proto",
            "../../proto/pulse/v1/admin.proto",
            "../../proto/prometheus/remote.proto",
        ],
        ["../../proto"],
    )?;
    tonic_prost_build::configure().compile_fds(fds)?;
    Ok(())
}
