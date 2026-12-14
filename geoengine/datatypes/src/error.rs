use crate::{
    collections::FeatureCollectionError,
    primitives::{BoundingBox2D, Coordinate2D, PrimitivesError, TimeInstance, TimeInterval},
    raster::RasterDataType,
    spatial_reference::{self, SpatialReference},
};
use geoengine_error::{ClassifiedError, ErrorSource};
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

#[derive(Debug, Snafu, IntoStaticStr, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum Error {
    #[snafu(display("Arrow internal error: {:?}", source))]
    #[classify(internal)]
    ArrowInternal { source: arrow::error::ArrowError },

    #[snafu(display("ProjInternal error: {:?}", source))]
    #[classify(internal)]
    ProjInternal { source: proj::ProjError },

    #[snafu(display("ProjInternal error: {source}"))]
    #[classify(internal)]
    ProjInternal2 { source: Box<dyn ErrorSource> },

    #[snafu(display("No CoordinateProjector available for: {:?} --> {:?}", from, to))]
    #[classify(invalid_input)]
    NoCoordinateProjector {
        from: SpatialReference,
        to: SpatialReference,
    },
    #[snafu(display(
        "Could not resolve a Proj string for this SpatialReference: {}",
        spatial_ref
    ))]
    #[classify(invalid_input)]
    ProjStringUnresolvable { spatial_ref: SpatialReference },

    #[snafu(display("Field is reserved or already in use: {}", name))]
    #[classify(invalid_input)]
    ColumnNameConflict { name: String },

    #[snafu(display("Start `{}` must be before end `{}`", start, end))]
    #[classify(invalid_input)]
    TimeIntervalEndBeforeStart { start: i64, end: i64 },

    #[snafu(display(
        "{} cannot be unioned with {} since the intervals are neither intersecting nor contiguous",
        i1,
        i2
    ))]
    #[classify(internal)]
    TimeIntervalUnmatchedIntervals { i1: TimeInterval, i2: TimeInterval },

    #[snafu(display("Time step must be greater than zero, got: {}", step))]
    #[classify(invalid_input)]
    TimeStepStepMustBeGreaterThanZero { step: u32 },

    #[snafu(display(
        "{} must be larger than {} and {} must be smaller than {}",
        start.inner(),
        min.inner(),
        end.inner(),
        max.inner()
    ))]
    #[classify(invalid_input)]
    TimeIntervalOutOfBounds {
        start: TimeInstance,
        end: TimeInstance,
        min: TimeInstance,
        max: TimeInstance,
    },

    #[snafu(display(
        "{:?} is not a valid index in the bounds {:?}, {:?} ",
        index,
        min_index,
        max_index,
    ))]
    #[classify(internal)]
    GridIndexOutOfBounds {
        index: Vec<isize>,
        min_index: Vec<isize>,
        max_index: Vec<isize>,
    },

    #[snafu(display("{:?} is not a valid index in the bounds 0, {:?} ", index, max_index,))]
    #[classify(internal)]
    LinearIndexOutOfBounds { index: usize, max_index: usize },

    #[snafu(display("Invalid GridIndex ({:?}), reason: \"{}\".", grid_index, description))]
    #[classify(internal)]
    InvalidGridIndex {
        grid_index: Vec<usize>,
        description: &'static str,
    },

    #[snafu(display("Invalid raster operation. Reason: \"{}\".", description))]
    #[classify(internal)]
    InvalidRasterOperation { description: &'static str },

    #[snafu(display(
        "Dimension capacity  ≠ data capacity ({} ≠ {})",
        dimension_cap,
        data_cap
    ))]
    #[classify(internal)]
    DimensionCapacityDoesNotMatchDataCapacity {
        dimension_cap: usize,
        data_cap: usize,
    },

    #[snafu(display(
        "The conditions ll.x <= ur.x && ll.y <= ur.y are not met by ll:{} ur:{}",
        lower_left_coordinate,
        upper_right_coordinate
    ))]
    #[classify(invalid_input)]
    InvalidBoundingBox {
        lower_left_coordinate: Coordinate2D,
        upper_right_coordinate: Coordinate2D,
    },

    #[snafu(display(
        "Mask length ≠ collection length ({} ≠ {})",
        mask_length,
        collection_length
    ))]
    #[classify(internal)]
    MaskLengthDoesNotMatchCollectionLength {
        mask_length: usize,
        collection_length: usize,
    },

    #[snafu(display("Feature collection error: {source}"))]
    #[classify(label)]
    FeatureCollection { source: FeatureCollectionError },

    #[snafu(display("FeatureData exception: {}", details))]
    #[classify(internal)]
    FeatureData { details: String },

    #[snafu(display("FeatureCollectionBuilder exception: {}", details))]
    #[classify(internal)]
    FeatureCollectionBuilder { details: String },

    #[snafu(display("Plot exception: {}", details))]
    #[classify(invalid_input)]
    Plot { details: String },

    #[snafu(display("Colorizer exception: {}", details))]
    #[classify(internal)]
    Colorizer { details: String },

    #[snafu(display("Primitives error: {source}"))]
    #[classify(label)]
    Primitives { source: PrimitivesError },

    #[snafu(display("Blit exception: {}", details))]
    #[classify(internal)]
    Blit { details: String },
    #[snafu(display("NonMatchingRasterTypes: a=\"{:?}\", b=\"{:?}\"", a, b))]
    #[classify(internal)]
    NonMatchingRasterTypes {
        a: RasterDataType,
        b: RasterDataType,
    },
    #[snafu(display(
        "Invalid Grid bounds: Each eleemnt in {:?} must be <= the corresponding element in {:?}.",
        min,
        max
    ))]
    #[classify(internal)]
    InvalidGridBounds { min: Vec<isize>, max: Vec<isize> },
    #[snafu(display(
        "Invalid GeoTransform: the origin ({origin_coordinate:?}) must be finite and the pixel sizes (x: {x_pixel_size}, y: {y_pixel_size}) must be finite and non-zero."
    ))]
    #[classify(invalid_input)]
    InvalidGeoTransform {
        origin_coordinate: Coordinate2D,
        x_pixel_size: f64,
        y_pixel_size: f64,
    },
    #[snafu(display("Invalid tile size {y_size}x{x_size}: both axes must be non-zero."))]
    #[classify(internal)]
    InvalidTileSize { y_size: usize, x_size: usize },
    #[snafu(display("InvalidSpatialReferenceString: {}", spatial_reference_string))]
    #[classify(invalid_input)]
    InvalidSpatialReferenceString { spatial_reference_string: String },

    #[snafu(display("ParseU32: {}", source))]
    #[classify(invalid_input, internal_message)]
    ParseU32 {
        source: <u32 as std::str::FromStr>::Err,
    },
    #[classify(internal)]
    InvalidTypedGridConversion,
    #[classify(internal)]
    InvalidTypedValueConversion,

    #[classify(invalid_input)]
    InvalidUuid,

    #[snafu(display("NoDateTimeValid: {:?}", time_instance))]
    #[classify(invalid_input)]
    NoDateTimeValid { time_instance: TimeInstance },

    #[snafu(display("The datetime {year}-{month:02}-{day:02} is out of bounds."))]
    #[classify(invalid_input)]
    DateTimeOutOfBounds { year: i32, month: u32, day: u32 },

    #[snafu(display(
        "The supplied spatial bounds are empty: {} {}",
        lower_left_coordinate,
        upper_right_coordinate
    ))]
    #[classify(invalid_input)]
    EmptySpatialBounds {
        lower_left_coordinate: Coordinate2D,
        upper_right_coordinate: Coordinate2D,
    },

    #[snafu(display("GdalError: {}", source))]
    #[classify(internal)]
    Gdal { source: gdal::errors::GdalError },

    #[classify(internal)]
    GdalRasterDataTypeNotSupported,

    #[classify(internal)]
    NoMatchingVectorDataTypeForOgrGeometryType,

    #[classify(internal)]
    NoMatchingFeatureDataTypeForOgrFieldType,

    #[snafu(display("The proj definition \"{proj_definition}\" is invalid."))]
    #[classify(invalid_input)]
    InvalidProjDefinition { proj_definition: String },
    #[snafu(display("The proj definition \"{proj_string}\" does not define an area of use."))]
    #[classify(invalid_input)]
    NoAreaOfUseDefined { proj_string: String },
    #[snafu(display("{bounds_a} does not intersect with {bounds_b}"))]
    #[classify(invalid_input)]
    SpatialBoundsDoNotIntersect {
        bounds_a: BoundingBox2D,
        bounds_b: BoundingBox2D,
    },

    #[snafu(display("The output box {bbox} is empty"))]
    #[classify(invalid_input)]
    OutputBboxEmpty { bbox: BoundingBox2D },

    #[classify(internal)]
    WrongMetadataType,

    #[snafu(display(
        "The conditions ul.x < lr.x && ul.y > lr.y are not met by ul:{} lr:{}",
        upper_left_coordinate,
        lower_right_coordinate
    ))]
    #[classify(invalid_input)]
    InvalidSpatialPartition {
        upper_left_coordinate: Coordinate2D,
        lower_right_coordinate: Coordinate2D,
    },

    #[snafu(display("Missing raster property: {}", property))]
    #[classify(internal)]
    MissingRasterProperty { property: String },

    #[classify(invalid_input)]
    TimeStepIterStartMustNotBeBeginOfTime,

    #[snafu(display(
        "The number designated as minimum ({min}) is bigger than the maximum ({max})"
    ))]
    #[classify(invalid_input)]
    MinMustBeSmallerThanMax { min: f64, max: f64 },

    #[snafu(display("The colorizer cannot be rescaled: {colorizer}"))]
    #[classify(invalid_input)]
    ColorizerRescaleNotSupported { colorizer: String },

    #[snafu(display("The spatial reference {a} does not intersect with {b}"))]
    #[classify(invalid_input)]
    SpatialReferencesDoNotIntersect {
        a: SpatialReference,
        b: SpatialReference,
    },

    #[snafu(display("IO error"))]
    #[classify(internal)]
    Io { source: std::io::Error },

    #[snafu(display("The sub path '{}' escapes the base path '{}'", sub_path.display(), base.display()))]
    #[classify(invalid_input, internal_message)]
    SubPathMustNotEscapeBasePath { base: PathBuf, sub_path: PathBuf },

    #[classify(internal)]
    UnexpectedInvalidDbTypeConversion,

    #[classify(invalid_input)]
    DuplicateBandInQueryBandSelection,
    #[classify(invalid_input)]
    QueryBandSelectionMustNotBeEmpty,

    #[classify(internal)]
    TilingGeoTransformOriginCoordinateMismatch,
    #[classify(internal)]
    TilingGeoTransformResolutionMissmatch,
    #[snafu(display("Invalid number of suffixes, expected {} found {}", expected, found))]
    #[classify(invalid_input)]
    InvalidNumberOfSuffixes { expected: usize, found: usize },
    #[snafu(display("Insufficient number of suffixes"))]
    #[classify(invalid_input)]
    InsufficientNumberOfSuffixes,
    #[snafu(display("Duplicate suffixes are not allowed"))]
    #[classify(invalid_input)]
    DuplicateSuffixesNotAllowed,
    #[snafu(display("Empty name is not allowed"))]
    #[classify(invalid_input)]
    EmptyNameNotAllowed,
    #[snafu(display("Duplicate name is not allowed"))]
    #[classify(invalid_input)]
    DuplicateNameNotAllowed,
    #[snafu(display("Invalid number of new names, expected{} found {}", expected, found))]
    #[classify(invalid_input)]
    InvalidNumberOfNewNames { expected: usize, found: usize },
    #[classify(invalid_input)]
    NoIntersectionWithTargetProjection {
        srs_in: SpatialReference,
        srs_out: SpatialReference,
        bounds: BoundingBox2D,
    },
    #[classify(label)]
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
