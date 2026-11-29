//! Envoy v1.40.2 external processing adapters and bindings.

mod multipart;
mod observe;
mod processor;

// These lints concern shapes and accessor names inherited from upstream schemas.
#[allow(clippy::large_enum_variant, clippy::len_without_is_empty)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/envoy_api.rs"));
}

pub use generated::*;
pub use multipart::MultipartProcessor;
pub use observe::{ObserveProcessor, ObserveProcessorStats};
pub use processor::BufferedProcessor;
