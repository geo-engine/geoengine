use crate::{
    collections::FeatureCollectionError,
    primitives::{BoundingBox2D, Coordinate2D, PrimitivesError, TimeInstance, TimeInterval},
    raster::RasterDataType,
    spatial_reference::{self, SpatialReference},
};
use geoengine_error::{ErrorSource, classified_error};
use snafu::{ErrorCompat, IntoError, prelude::*};
use std::{convert::Infallible, path::PathBuf};
use strum::IntoStaticStr;

use crate::util::Result;

pub trait BoxedResultExt<T, E>: Sized {
    fn boxed_context<C, E2>(self, context: C) -> Result<T, E2>
    where
        C: IntoError<E2, Source = Box<dyn ErrorSource>>,
        E2: std::error::Error + ErrorCompat;
}

impl<T, E> BoxedResultExt<T, E> for Result<T, E>
where
    E: ErrorSource,
{
    fn boxed_context<C, E2>(self, context: C) -> Result<T, E2>
    where
        C: IntoError<E2, Source = Box<dyn ErrorSource>>,
        E2: std::error::Error + ErrorCompat,
    {
        self.map_err(|e| Box::new(e) as Box<dyn ErrorSource>)
            .context(context)
    }
}

#[classified_error]
#[derive(IntoStaticStr)]
pub enum Error {
    #[error(internal, "Arrow internal error: {:?}", source)]
    ArrowInternal { source: arrow::error::ArrowError },

    #[error(internal, "ProjInternal error: {:?}", source)]
    ProjInternal { source: proj::ProjError },

    #[error(internal, "ProjInternal error: {source}")]
    ProjInternal2 { source: Box<dyn ErrorSource> },

    #[error(
        invalid_input,
        "No CoordinateProjector available for: {:?} --> {:?}",
        from,
        to
    )]
    NoCoordinateProjector {
        from: SpatialReference,
        to: SpatialReference,
    },
    #[error(
        invalid_input,
        "Could not resolve a Proj string for this SpatialReference: {}",
        spatial_ref
    )]
    ProjStringUnresolvable { spatial_ref: SpatialReference },

    #[error(invalid_input, "Field is reserved or already in use: {}", name)]
    ColumnNameConflict { name: String },

    #[error(invalid_input, "Start `{}` must be before end `{}`", start, end)]
    TimeIntervalEndBeforeStart { start: i64, end: i64 },

    #[error(
        internal,
        "{} cannot be unioned with {} since the intervals are neither intersecting nor contiguous",
        i1,
        i2
    )]
    TimeIntervalUnmatchedIntervals { i1: TimeInterval, i2: TimeInterval },

    #[error(invalid_input, "Time step must be greater than zero, got: {}", step)]
    TimeStepStepMustBeGreaterThanZero { step: u32 },

    #[error(
        invalid_input,
        "{} must be larger than {} and {} must be smaller than {}",
        start.inner(),
        min.inner(),
        end.inner(),
        max.inner()
    )]
    TimeIntervalOutOfBounds {
        start: TimeInstance,
        end: TimeInstance,
        min: TimeInstance,
        max: TimeInstance,
    },

    #[error(
        internal,
        "{:?} is not a valid index in the bounds {:?}, {:?} ",
        index,
        min_index,
        max_index
    )]
    GridIndexOutOfBounds {
        index: Vec<isize>,
        min_index: Vec<isize>,
        max_index: Vec<isize>,
    },

    #[error(
        internal,
        "{:?} is not a valid index in the bounds 0, {:?} ",
        index,
        max_index
    )]
    LinearIndexOutOfBounds { index: usize, max_index: usize },

    #[error(
        internal,
        "Invalid GridIndex ({:?}), reason: \"{}\".",
        grid_index,
        description
    )]
    InvalidGridIndex {
        grid_index: Vec<usize>,
        description: &'static str,
    },

    #[error(internal, "Invalid raster operation. Reason: \"{}\".", description)]
    InvalidRasterOperation { description: &'static str },

    #[error(
        internal,
        "Dimension capacity  ≠ data capacity ({} ≠ {})",
        dimension_cap,
        data_cap
    )]
    DimensionCapacityDoesNotMatchDataCapacity {
        dimension_cap: usize,
        data_cap: usize,
    },

    #[error(
        invalid_input,
        "The conditions ll.x <= ur.x && ll.y <= ur.y are not met by ll:{} ur:{}",
        lower_left_coordinate,
        upper_right_coordinate
    )]
    InvalidBoundingBox {
        lower_left_coordinate: Coordinate2D,
        upper_right_coordinate: Coordinate2D,
    },

    #[error(
        internal,
        "Mask length ≠ collection length ({} ≠ {})",
        mask_length,
        collection_length
    )]
    MaskLengthDoesNotMatchCollectionLength {
        mask_length: usize,
        collection_length: usize,
    },

    #[error(label, "Feature collection error: {source}")]
    FeatureCollection { source: FeatureCollectionError },

    #[error(internal, "FeatureData exception: {}", details)]
    FeatureData { details: String },

    #[error(internal, "FeatureCollectionBuilder exception: {}", details)]
    FeatureCollectionBuilder { details: String },

    #[error(invalid_input, "Plot exception: {}", details)]
    Plot { details: String },

    #[error(internal, "Colorizer exception: {}", details)]
    Colorizer { details: String },

    #[error(label, "Primitives error: {source}")]
    Primitives { source: PrimitivesError },

    #[error(internal, "Blit exception: {}", details)]
    Blit { details: String },
    #[error(internal, "NonMatchingRasterTypes: a=\"{:?}\", b=\"{:?}\"", a, b)]
    NonMatchingRasterTypes {
        a: RasterDataType,
        b: RasterDataType,
    },
    #[error(
        internal,
        "Invalid Grid bounds: Each eleemnt in {:?} must be <= the corresponding element in {:?}.",
        min,
        max
    )]
    InvalidGridBounds { min: Vec<isize>, max: Vec<isize> },
    #[error(
        invalid_input,
        "Invalid GeoTransform: the origin ({origin_coordinate:?}) must be finite and the pixel sizes (x: {x_pixel_size}, y: {y_pixel_size}) must be finite and non-zero."
    )]
    InvalidGeoTransform {
        origin_coordinate: Coordinate2D,
        x_pixel_size: f64,
        y_pixel_size: f64,
    },
    #[error(
        internal,
        "Invalid tile size {y_size}x{x_size}: both axes must be non-zero."
    )]
    InvalidTileSize { y_size: usize, x_size: usize },
    #[error(
        invalid_input,
        "InvalidSpatialReferenceString: {}",
        spatial_reference_string
    )]
    InvalidSpatialReferenceString { spatial_reference_string: String },

    #[error(invalid_input, internal_message, "ParseU32: {}", source)]
    ParseU32 {
        source: <u32 as std::str::FromStr>::Err,
    },
    #[error(internal)]
    InvalidTypedGridConversion,
    #[error(internal)]
    InvalidTypedValueConversion,

    #[error(invalid_input)]
    InvalidUuid,

    #[error(invalid_input, "NoDateTimeValid: {:?}", time_instance)]
    NoDateTimeValid { time_instance: TimeInstance },

    #[error(
        invalid_input,
        "The datetime {year}-{month:02}-{day:02} is out of bounds."
    )]
    DateTimeOutOfBounds { year: i32, month: u32, day: u32 },

    #[error(
        invalid_input,
        "The supplied spatial bounds are empty: {} {}",
        lower_left_coordinate,
        upper_right_coordinate
    )]
    EmptySpatialBounds {
        lower_left_coordinate: Coordinate2D,
        upper_right_coordinate: Coordinate2D,
    },

    #[error(internal, "GdalError: {}", source)]
    Gdal { source: gdal::errors::GdalError },

    #[error(internal)]
    GdalRasterDataTypeNotSupported,

    #[error(internal)]
    NoMatchingVectorDataTypeForOgrGeometryType,

    #[error(internal)]
    NoMatchingFeatureDataTypeForOgrFieldType,

    #[error(invalid_input, "The proj definition \"{proj_definition}\" is invalid.")]
    InvalidProjDefinition { proj_definition: String },
    #[error(
        invalid_input,
        "The proj definition \"{proj_string}\" does not define an area of use."
    )]
    NoAreaOfUseDefined { proj_string: String },
    #[error(invalid_input, "{bounds_a} does not intersect with {bounds_b}")]
    SpatialBoundsDoNotIntersect {
        bounds_a: BoundingBox2D,
        bounds_b: BoundingBox2D,
    },

    #[error(invalid_input, "The output box {bbox} is empty")]
    OutputBboxEmpty { bbox: BoundingBox2D },

    #[error(internal)]
    WrongMetadataType,

    #[error(
        invalid_input,
        "The conditions ul.x < lr.x && ul.y > lr.y are not met by ul:{} lr:{}",
        upper_left_coordinate,
        lower_right_coordinate
    )]
    InvalidSpatialPartition {
        upper_left_coordinate: Coordinate2D,
        lower_right_coordinate: Coordinate2D,
    },

    #[error(internal, "Missing raster property: {}", property)]
    MissingRasterProperty { property: String },

    #[error(invalid_input)]
    TimeStepIterStartMustNotBeBeginOfTime,

    #[error(invalid_input, "`{duration}` is not a valid time step: {reason}")]
    InvalidTimeStepDuration {
        duration: String,
        reason: &'static str,
    },

    #[error(
        invalid_input,
        "The time interval contains too many time steps: {steps}"
    )]
    TooManyTimeSteps { steps: i64 },

    #[error(
        invalid_input,
        "The number designated as minimum ({min}) is bigger than the maximum ({max})"
    )]
    MinMustBeSmallerThanMax { min: f64, max: f64 },

    #[error(invalid_input, "The colorizer cannot be rescaled: {colorizer}")]
    ColorizerRescaleNotSupported { colorizer: String },

    #[error(invalid_input, "The spatial reference {a} does not intersect with {b}")]
    SpatialReferencesDoNotIntersect {
        a: SpatialReference,
        b: SpatialReference,
    },

    #[error(internal, "IO error")]
    Io { source: std::io::Error },

    #[error(
        invalid_input,
        internal_message,
        "The sub path '{}' escapes the base path '{}'",
        sub_path.display(),
        base.display()
    )]
    SubPathMustNotEscapeBasePath { base: PathBuf, sub_path: PathBuf },

    #[error(internal)]
    UnexpectedInvalidDbTypeConversion,

    #[error(invalid_input)]
    DuplicateBandInQueryBandSelection,
    #[error(invalid_input)]
    QueryBandSelectionMustNotBeEmpty,

    #[error(internal)]
    TilingGeoTransformOriginCoordinateMismatch,
    #[error(internal)]
    TilingGeoTransformResolutionMissmatch,
    #[error(
        invalid_input,
        "Invalid number of suffixes, expected {} found {}",
        expected,
        found
    )]
    InvalidNumberOfSuffixes { expected: usize, found: usize },
    #[error(invalid_input, "Insufficient number of suffixes")]
    InsufficientNumberOfSuffixes,
    #[error(invalid_input, "Duplicate suffixes are not allowed")]
    DuplicateSuffixesNotAllowed,
    #[error(invalid_input, "Empty name is not allowed")]
    EmptyNameNotAllowed,
    #[error(invalid_input, "Duplicate name is not allowed")]
    DuplicateNameNotAllowed,
    #[error(
        invalid_input,
        "Invalid number of new names, expected{} found {}",
        expected,
        found
    )]
    InvalidNumberOfNewNames { expected: usize, found: usize },
    #[error(invalid_input)]
    NoIntersectionWithTargetProjection {
        srs_in: SpatialReference,
        srs_out: SpatialReference,
        bounds: BoundingBox2D,
    },
    #[error(label)]
    GeodesyProjector {
        source: spatial_reference::GeodesyProjectorError,
    },
}

impl From<arrow::error::ArrowError> for Error {
    fn from(source: arrow::error::ArrowError) -> Self {
        Error::ArrowInternal { source }
    }
}

impl From<proj::ProjError> for Error {
    fn from(source: proj::ProjError) -> Self {
        Error::ProjInternal { source }
    }
}

impl From<Infallible> for Error {
    fn from(_: Infallible) -> Self {
        unreachable!("This function cannot be called on a non-failing type")
    }
}

impl From<gdal::errors::GdalError> for Error {
    fn from(gdal_error: gdal::errors::GdalError) -> Self {
        Self::Gdal { source: gdal_error }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io { source: e }
    }
}

impl From<crate::spatial_reference::GeodesyProjectorError> for Error {
    fn from(source: crate::spatial_reference::GeodesyProjectorError) -> Self {
        Self::GeodesyProjector { source }
    }
}

#[cfg(test)]
mod classification_tests {
    use super::*;
    use geoengine_error::ClassifiedError;
    use geoengine_error::{ErrorKind, ErrorReport, Visibility};

    #[test]
    fn it_classifies_invalid_user_values_as_public_invalid_input() {
        let error = Error::InvalidBoundingBox {
            lower_left_coordinate: Coordinate2D::new(1., 1.),
            upper_right_coordinate: Coordinate2D::new(0., 0.),
        };

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.visibility(), Visibility::Public);
        assert!(!error.is_transient());
        assert!(error.classified_source().is_none());
    }

    #[test]
    fn it_classifies_io_errors_as_internal() {
        let error = Error::Io {
            source: std::io::Error::other("disk full"),
        };

        assert_eq!(error.kind(), ErrorKind::Internal);
        assert_eq!(error.visibility(), Visibility::Internal);
        assert_eq!(ErrorReport::public(&error).messages(), Vec::<String>::new());
    }

    #[test]
    fn it_delegates_bundling_variants_to_their_source() {
        let error = Error::FeatureCollection {
            source: FeatureCollectionError::ColumnDoesNotExist {
                name: "foo".to_string(),
            },
        };

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(
            error.classified_source().map(ClassifiedError::kind),
            Some(ErrorKind::InvalidInput)
        );
        assert_eq!(
            ErrorReport::public(&error).messages(),
            ["ColumnDoesNotExist"]
        );
    }

    #[test]
    fn it_hides_the_paths_of_escaping_sub_paths() {
        let error = Error::SubPathMustNotEscapeBasePath {
            base: PathBuf::from("/data"),
            sub_path: PathBuf::from("../etc"),
        };

        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.visibility(), Visibility::Internal);
    }
}
