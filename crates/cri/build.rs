//! Generate the CRI v1 gRPC client from the vendored kubernetes proto.
//!
//! The proto (`proto/runtime/v1/api.proto`) is a verbatim copy of
//! `staging/src/k8s.io/cri-api/pkg/apis/runtime/v1/api.proto` from the
//! kubernetes v1.35 release. It is self-contained — proto3, no imports, no gogo
//! annotations — so vanilla tonic-build compiles it without extra include paths.
//!
//! We build only the client side: the kubelet is a CRI client, never a server.
//! The one exception is the test-only `fake-server` feature, which also emits
//! the server traits so `fake.rs` can host an in-process fake runtime (#1115).

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto = "proto/runtime/v1/api.proto";

    // prost does not implement the `debug_redact` field option, so the derived
    // `Debug` of `AuthConfig` is skipped and `src/lib.rs` hand-writes one that
    // redacts the four secret fields. The vendored api.proto keeps `[debug_redact = true]` out because the protoc on CI predates that option.
    let mut config = prost_build::Config::new();
    config.skip_debug([".runtime.v1.AuthConfig"]);

    tonic_build::configure()
        .build_server(cfg!(feature = "fake-server"))
        .build_client(true)
        .compile_protos_with_config(config, &[proto], &["proto"])?;

    println!("cargo:rerun-if-changed={proto}");
    Ok(())
}
