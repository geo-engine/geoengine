use geoengine_error::ClassifiedError;
use snafu::Snafu;

use super::SpatialReference;

/// Errors of spatial references and of the projections between them that PROJ and GDAL report.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[classify(strict)]
pub enum SpatialReferenceError {
    #[snafu(display("PROJ cannot resolve the definition of {spatial_reference}"))]
    #[classify(invalid_input)]
    ResolveProjDefinition {
        spatial_reference: SpatialReference,
        source: proj::ProjCreateError,
    },

    #[snafu(display("Cannot project coordinates from {from} to {to}"))]
    #[classify(internal)]
    ProjectCoordinates {
        from: SpatialReference,
        to: SpatialReference,
        source: proj::ProjError,
    },

    #[snafu(display("Cannot read the area of use of {spatial_reference}"))]
    #[classify(internal)]
    ReadAreaOfUse {
        spatial_reference: SpatialReference,
        source: proj::ProjError,
    },

    #[snafu(display("The proj string of {spatial_reference} contains a nul byte"))]
    #[classify(internal)]
    ProjStringContainsNul {
        spatial_reference: SpatialReference,
        source: std::ffi::NulError,
    },

    #[snafu(display("Cannot create a GDAL spatial reference for {spatial_reference}"))]
    #[classify(internal)]
    CreateGdalSpatialReference {
        spatial_reference: SpatialReference,
        source: gdal::errors::GdalError,
    },

    #[snafu(display("Cannot read the authority of a GDAL spatial reference"))]
    #[classify(internal)]
    ReadGdalSpatialReferenceAuthority { source: gdal::errors::GdalError },
}
