//! Zero-dependency static metadata for coordinate reference systems (CRS),
//! generated from PROJ's database.
//!
//! The `registry` module provides a [`CrsBounds`] entry for every known EPSG and ESRI
//! code: the WGS 84 (longitude/latitude) bounds, the native projected bounds
//! (if any), the unit and its meters-per-unit factor, the axis order, plus optional code and
//! name fields gated by cargo features.
//!
//! This crate intentionally contains **only static data** and no logic: it can
//! be compiled and linked without PROJ, geodesy or any other dependency. The
//! actual coordinate projection ("the CRS maths", i.e. the projectors with
//! their runtime behavior and heavy dependencies) deliberately lives in
//! `geoengine-datatypes` (`spatial_reference`), which consumes this crate for
//! metadata lookups.
//!
//! The generated registries live in `registry/epsg_registry.rs` and
//! `registry/esri_registry.rs`, one per authority, and are included by `registry/mod.rs`.

mod registry;

pub use registry::{Authority, AxisOrder, CrsBounds, CrsType};
