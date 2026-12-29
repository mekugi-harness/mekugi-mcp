fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build scripts run single-threaded before invoking tonic-build.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }
    let proto_files = ["../../proto/devbox_agent_v1.proto"];
    for proto_file in &proto_files {
        println!("cargo:rerun-if-changed={proto_file}");
    }
    tonic_prost_build::configure()
        .type_attribute(
            ".mekugi.devbox.v1.ExecResponse",
            "#[derive(serde::Serialize)]",
        )
        .type_attribute(
            ".mekugi.devbox.v1.WaitResponse",
            "#[derive(serde::Serialize)]",
        )
        .build_server(true)
        .build_client(true)
        .compile_protos(&proto_files, &["../../proto"])?;
    Ok(())
}
