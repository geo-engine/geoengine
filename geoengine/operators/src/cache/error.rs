use geoengine_error::classified_error;

#[classified_error]
pub enum CacheError {
    #[error(internal)]
    LandingZoneRatioMustBeLargerThanZero,
    #[error(internal)]
    LandingZoneRatioMustBeSmallerThenHalfCacheSize,
    #[error(internal)]
    ElementAndQueryDoNotIntersect,
    #[error(internal)]
    NotEnoughSpaceInLandingZone,
    #[error(internal)]
    NotEnoughSpaceInCache,
    #[error(internal)]
    QueryNotFoundInLandingZone,
    #[error(internal)]
    OperatorCacheEntryNotFound,
    #[error(internal)]
    InvalidTypeForInsertion,
    #[error(internal, "The Element inserted into the cache is already expired")]
    TileExpiredBeforeInsertion,
    #[error(internal)]
    NegativeSizeOfLandingZone,
    #[error(internal)]
    NegativeSizeOfCache,
    #[error(internal)]
    QueryIdAlreadyInLandingZone,
    #[error(internal)]
    CacheEntryIdAlreadyInCache,
    #[error(internal)]
    CouldNotFilterResults,
    #[error(internal, "Compressed element could not be decompressed")]
    CouldNotDecompressElement {
        source: lz4_flex::block::DecompressError,
    },
    #[error(internal)]
    BlockingElementConversion,
    #[error(internal, "A shared read panicked")]
    SharedReadFailed,
    #[error(wrapping, "Could not run compression task")]
    CouldNotRunCompressionTask {
        source: crate::util::SpawnedTaskError,
    },
    #[error(wrapping, "Could not run decompression task")]
    CouldNotRunDecompressionTask {
        source: crate::util::SpawnedTaskError,
    },
    #[error(internal, "Could not convert Arrow element to bytes")]
    CouldNotWriteElementToBytes { source: arrow::error::ArrowError },
    #[error(internal, "Could not convert bytes to Arrow element")]
    CouldNotReadElementFromBytes { source: arrow::error::ArrowError },
    #[error(
        internal,
        "The type of the cached element does not match the requested type"
    )]
    InvalidTypeForRetrieval,
    #[error(
        internal,
        "The wrapped operator did not produce a tile for the requested query"
    )]
    SourceProducedNoTile,
    /// The time query failed; its error is shared by the error items of all tiles of the time
    /// step, and keeps its context, e.g. the operator that failed.
    #[error(
        wrapping,
        "Could not resolve the time query needed to look up the cache"
    )]
    TimeQueryFailed {
        source: std::sync::Arc<crate::error::Error>,
    },
}
