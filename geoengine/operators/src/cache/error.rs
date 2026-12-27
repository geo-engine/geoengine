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
    #[error(internal, "Could not run compression task")]
    CouldNotRunCompressionTask { source: tokio::task::JoinError },
    #[error(internal, "Could not run decompression task")]
    CouldNotRunDecompressionTask { source: tokio::task::JoinError },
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
    #[error(
        internal,
        "The wrapped operator returned tile {found} where the stream order requires {expected}"
    )]
    UnexpectedTileFromSource { expected: String, found: String },
}
