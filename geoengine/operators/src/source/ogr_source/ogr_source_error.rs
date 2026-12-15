use gdal::errors::GdalError;
use geoengine_error::ClassifiedError;
use snafu::Snafu;

/// Errors of GDAL while the OGR source reads the features of a vector dataset.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(context(suffix(false)), visibility(pub(crate)), module(ogr_error))]
#[classify(strict)]
pub enum OgrSourceError {
    #[snafu(display("Cannot execute the SQL query '{query}' on the OGR dataset"))]
    #[classify(internal)]
    ExecuteSqlQuery { query: String, source: GdalError },

    #[snafu(display("Cannot open the layer '{layer}' of the OGR dataset"))]
    #[classify(internal)]
    OpenLayer { layer: String, source: GdalError },

    #[snafu(display("Cannot set the attribute filter '{filter}' on the OGR layer"))]
    #[classify(internal)]
    SetAttributeFilter { filter: String, source: GdalError },

    #[snafu(display("Cannot read the field '{field}' of a feature"))]
    #[classify(internal)]
    ReadField { field: String, source: GdalError },

    #[snafu(display("Cannot read the geometry of a feature"))]
    #[classify(internal)]
    ReadGeometry { source: GdalError },
}
