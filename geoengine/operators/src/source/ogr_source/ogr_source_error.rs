use gdal::errors::GdalError;
use geoengine_error::classified_error;

/// Errors of GDAL while the OGR source reads the features of a vector dataset.
#[classified_error(module = ogr_error, strict)]
pub enum OgrSourceError {
    #[error(internal, "Cannot execute the SQL query '{query}' on the OGR dataset")]
    ExecuteSqlQuery { query: String, source: GdalError },

    #[error(internal, "Cannot open the layer '{layer}' of the OGR dataset")]
    OpenLayer { layer: String, source: GdalError },

    #[error(
        internal,
        "Cannot set the attribute filter '{filter}' on the OGR layer"
    )]
    SetAttributeFilter { filter: String, source: GdalError },

    #[error(internal, "Cannot read the field '{field}' of a feature")]
    ReadField { field: String, source: GdalError },

    #[error(internal, "Cannot read the geometry of a feature")]
    ReadGeometry { source: GdalError },
}
