use std::error::Error;

fn main() -> Result<(), Box<dyn Error>> {
    let root = "../../proto";
    let schema = "../../proto/ocip/v1alpha1/inspection.proto";
    println!("cargo:rerun-if-changed={schema}");

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    tonic_prost_build::configure().compile_with_config(config, &[schema], &[root])?;
    Ok(())
}
