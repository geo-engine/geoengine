use geoengine_error::ClassifiedError;
use snafu::Snafu;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))]
pub enum CacheError {
    #[classify(internal)]
    LandingZoneRatioMustBeLargerThanZero,
    #[classify(internal)]
    LandingZoneRatioMustBeSmallerThenHalfCacheSize,
    #[classify(internal)]
    ElementAndQueryDoNotIntersect,
    #[classify(internal)]
    NotEnoughSpaceInLandingZone,
    #[classify(internal)]
    NotEnoughSpaceInCache,
    #[classify(internal)]
    QueryNotFoundInLandingZone,
    #[classify(internal)]
    OperatorCacheEntryNotFound,
    #[classify(internal)]
    InvalidTypeForInsertion,
    #[snafu(display("The Element inserted into the cache is already expired"))]
    #[classify(internal)]
    TileExpiredBeforeInsertion,
    #[classify(internal)]
    NegativeSizeOfLandingZone,
    #[classify(internal)]
    NegativeSizeOfCache,
    #[classify(internal)]
    QueryIdAlreadyInLandingZone,
    #[classify(internal)]
    CacheEntryIdAlreadyInCache,
    #[classify(internal)]
    CouldNotFilterResults,
    #[snafu(display("Compressed element could not be decompressed"))]
    #[classify(internal)]
    CouldNotDecompressElement {
        source: lz4_flex::block::DecompressError,
    },
    #[classify(internal)]
    BlockingElementConversion,
    #[snafu(display("A shared read panicked"))]
    #[classify(internal)]
    SharedReadFailed,
    #[snafu(display("Could not run compression task"))]
    #[classify(internal)]
    CouldNotRunCompressionTask { source: tokio::task::JoinError },
    #[snafu(display("Could not run decompression task"))]
    #[classify(internal)]
    CouldNotRunDecompressionTask { source: tokio::task::JoinError },
    #[snafu(display("Could not convert Arrow element to bytes"))]
    #[classify(internal)]
    CouldNotWriteElementToBytes { source: arrow::error::ArrowError },
    #[snafu(display("Could not convert bytes to Arrow element"))]
    #[classify(internal)]
    CouldNotReadElementFromBytes { source: arrow::error::ArrowError },
    #[snafu(display("The type of the cached element does not match the requested type"))]
    #[classify(internal)]
    InvalidTypeForRetrieval,
    #[snafu(display("The wrapped operator did not produce a tile for the requested query"))]
    #[classify(internal)]
    SourceProducedNoTile,
    #[snafu(display("Could not resolve the time query needed to look up the cache: {message}"))]
    #[classify(internal)]
    TimeQueryFailed { message: String },
}
