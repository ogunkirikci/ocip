use std::{collections::HashSet, error::Error};

use prost::Message;
use prost_types::FileDescriptorSet;

const SCHEMA: &str = "schema/ext-proc-v1.40.2.bin";
const ROOT: &str = "envoy/service/ext_proc/v3/external_processor.proto";
const PACKAGE: &str = "envoy.service.ext_proc.v3";

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed={SCHEMA}");
    let descriptor = FileDescriptorSet::decode(std::fs::read(SCHEMA)?.as_slice())?;

    let mut files = HashSet::new();
    for file in &descriptor.file {
        if file.name().is_empty() || !files.insert(file.name()) {
            return Err(format!(
                "missing or duplicate Envoy descriptor path: {:?}",
                file.name()
            )
            .into());
        }
    }
    for file in &descriptor.file {
        for dependency in &file.dependency {
            if !files.contains(dependency.as_str()) {
                return Err(format!("{} imports missing file {dependency}", file.name()).into());
            }
        }
    }

    let process = descriptor
        .file
        .iter()
        .find(|file| file.name() == ROOT && file.package() == PACKAGE)
        .and_then(|file| {
            file.service
                .iter()
                .find(|service| service.name() == "ExternalProcessor")
        })
        .and_then(|service| {
            service
                .method
                .iter()
                .find(|method| method.name() == "Process")
        })
        .ok_or("missing Envoy ExternalProcessor.Process descriptor")?;
    if !process.client_streaming()
        || !process.server_streaming()
        || process.input_type() != ".envoy.service.ext_proc.v3.ProcessingRequest"
        || process.output_type() != ".envoy.service.ext_proc.v3.ProcessingResponse"
    {
        return Err("invalid Envoy ExternalProcessor.Process signature".into());
    }

    let mut config = tonic_prost_build::Config::new();
    config.bytes([
        ".envoy.service.ext_proc.v3.HttpBody.body",
        ".envoy.service.ext_proc.v3.StreamedBodyResponse.body",
    ]);
    tonic_prost_build::configure()
        .include_file("envoy_api.rs")
        .compile_fds_with_config(descriptor, config)?;
    Ok(())
}
