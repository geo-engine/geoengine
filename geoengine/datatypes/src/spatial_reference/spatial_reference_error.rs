use geoengine_error::classified_error;

use super::SpatialReference;

/// Errors of spatial references and of the projections between them that PROJ and GDAL report.
#[classified_error(strict)]
pub enum SpatialReferenceError {
    #[error(
        invalid_input,
        "PROJ cannot resolve the definition of {spatial_reference}"
    )]
    ResolveProjDefinition {
        spatial_reference: SpatialReference,
        source: proj::ProjCreateError,
    },

    #[error(internal, "Cannot project coordinates from {from} to {to}")]
    ProjectCoordinates {
        from: SpatialReference,
        to: SpatialReference,
        source: proj::ProjError,
    },

    #[error(internal, "Cannot read the area of use of {spatial_reference}")]
    ReadAreaOfUse {
        spatial_reference: SpatialReference,
        source: proj::ProjError,
    },

    #[error(internal, "The proj string of {spatial_reference} contains a nul byte")]
    ProjStringContainsNul {
        spatial_reference: SpatialReference,
        source: std::ffi::NulError,
    },

    #[error(
        internal,
        "Cannot create a GDAL spatial reference for {spatial_reference}"
    )]
    CreateGdalSpatialReference {
        spatial_reference: SpatialReference,
        source: gdal::errors::GdalError,
    },

    #[error(internal, "Cannot read the authority of a GDAL spatial reference")]
    ReadGdalSpatialReferenceAuthority { source: gdal::errors::GdalError },
}
