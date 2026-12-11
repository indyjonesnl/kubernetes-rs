//! Generate the plugin-registration gRPC client/server. (The CSI v1 proto lives
//! in `crates/csi`.)

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Plugin-registration (`pluginregistration.Registration`): client for the
    // kubelet plugin manager, server for the test fake plugin.
    let reg = "proto/pluginregistration/v1/api.proto";
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[reg], &["proto"])?;

    // PodResources (`v1.PodResourcesLister`): server only, served on the
    // kubelet's pod-resources socket.
    let podres = "proto/podresources/v1/api.proto";
    tonic_build::configure()
        .build_server(true)
        .build_client(false)
        .compile_protos(&[podres], &["proto"])?;

    println!("cargo:rerun-if-changed={reg}");
    println!("cargo:rerun-if-changed={podres}");

    // DRA kubelet plugin API (`DRAPlugin` v1 and v1beta1): client for the
    // kubelet, server for the test fake driver.
    let dra_v1 = "proto/dra/v1/api.proto";
    let dra_v1beta1 = "proto/dra/v1beta1/api.proto";
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[dra_v1, dra_v1beta1], &["proto/dra"])?;
    println!("cargo:rerun-if-changed={dra_v1}");
    println!("cargo:rerun-if-changed={dra_v1beta1}");
    Ok(())
}
