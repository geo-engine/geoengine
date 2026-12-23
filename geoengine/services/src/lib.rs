#![cfg_attr(
    test,
    allow(
        clippy::allow_attributes,
        clippy::allow_attributes_without_reason,
        reason = "exceptions in tests need no explanation"
    )
)]
pub mod api;
pub mod cli;
pub mod config;
pub mod contexts;
pub mod datasets;
pub mod error;
pub mod layers;
pub mod machine_learning;
pub mod permissions;
pub mod projects;
pub mod queries;
pub mod quota;
pub mod server;
pub mod stac;
pub mod tasks;
pub mod users;
#[macro_use]
pub mod util;
pub mod processing_graphs;

pub use geoengine_datatypes::test_data;

// re-export test macro
pub mod ge_context {
    pub use geoengine_macros::test;
}
