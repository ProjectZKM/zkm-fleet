fn main() {
    // The one stage.proto, fleet-proto's copy of the Ziren SDK's, with a vendored protoc.
    let proto = "../fleet-proto/proto";
    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path().expect("vendored protoc"));
    tonic_prost_build::configure()
        .build_server(false)
        .compile_with_config(config, &[format!("{proto}/stage/v1/stage.proto")], &[proto.to_owned()])
        .expect("compile stage.proto");
    println!("cargo:rerun-if-changed={proto}/stage/v1/stage.proto");
}
