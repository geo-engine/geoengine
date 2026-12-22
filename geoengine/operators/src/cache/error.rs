use snafu::Snafu;

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))]
pub enum CacheError {
    LandingZoneRatioMustBeLargerThanZero,
    LandingZoneRatioMustBeSmallerThenHalfCacheSize,
    ElementAndQueryDoNotIntersect,
    NotEnoughSpaceInLandingZone,
    NotEnoughSpaceInCache,
    QueryNotFoundInLandingZone,
    OperatorCacheEntryNotFound,
    InvalidTypeForInsertion,
    #[snafu(display("The Element inserted into the cache is already expired"))]
    TileExpiredBeforeInsertion,
    NegativeSizeOfLandingZone,
    NegativeSizeOfCache,
    QueryIdAlreadyInLandingZone,
    CacheEntryIdAlreadyInCache,
    CouldNotFilterResults,
    #[snafu(display("Compressed element could not be decompressed"))]
    CouldNotDecompressElement {
        source: lz4_flex::block::DecompressError,
    },
    BlockingElementConversion,
    #[snafu(display("A shared read panicked"))]
    SharedReadFailed,
    #[snafu(display("Could not run compression task"))]
    CouldNotRunCompressionTask {
        source: tokio::task::JoinError,
    },
    #[snafu(display("Could not run decompression task"))]
    CouldNotRunDecompressionTask {
        source: tokio::task::JoinError,
    },
    #[snafu(display("Could not convert Arrow element to bytes"))]
    CouldNotWriteElementToBytes {
        source: arrow::error::ArrowError,
    },
    #[snafu(display("Could not convert bytes to Arrow element"))]
    CouldNotReadElementFromBytes {
        source: arrow::error::ArrowError,
    },
    #[snafu(display("The type of the cached element does not match the requested type"))]
    InvalidTypeForRetrieval,
    #[snafu(display("The wrapped operator did not produce a tile for the requested query"))]
    SourceProducedNoTile,
    #[snafu(display("Could not resolve the time query needed to look up the cache: {message}"))]
    TimeQueryFailed {
        message: String,
    },
    /// A query that joined the computation of a tile failed, with `SingleFlightErrors::Share`.
    #[snafu(display("The computation of the tile that this query waited for failed: {reason}"))]
    JoinedComputationFailed {
        /// the error of the failed computation
        reason: String,
    },
}
