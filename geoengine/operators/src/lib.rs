#![cfg_attr(
    test,
    allow(
        clippy::allow_attributes,
        clippy::allow_attributes_without_reason,
        reason = "exceptions in tests need no explanation"
    )
)]
pub mod adapters;
#[macro_use]
pub mod engine;
pub mod cache;
pub mod error;
pub mod machine_learning;
pub mod meta;
pub mod mock;
pub mod optimization;
pub mod plot;
pub mod processing;
pub mod source;
pub mod util;

use geoengine_datatypes::test_data;
