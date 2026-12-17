-- optional tile size of a dataset, `NULL` means the configured default
CREATE TYPE "TileSize" AS (
    y bigint,
    x bigint
);

ALTER TYPE "GdalMetaDataRegular"
ADD ATTRIBUTE tile_size "TileSize";

ALTER TYPE "GdalMetaDataStatic"
ADD ATTRIBUTE tile_size "TileSize";

ALTER TYPE "GdalMetadataNetCdfCf"
ADD ATTRIBUTE tile_size "TileSize";

ALTER TYPE "GdalMetaDataList"
ADD ATTRIBUTE tile_size "TileSize";

ALTER TYPE "GdalMultiBand"
ADD ATTRIBUTE tile_size "TileSize";

ALTER TYPE "StacProviderDataset"
ADD ATTRIBUTE tile_size "TileSize";

-- optional tile origin of a dataset,
-- `NULL` means the pixel edge nearest to (0, 0)
ALTER TYPE "GdalMetaDataRegular"
ADD ATTRIBUTE tile_origin "Coordinate2D";

ALTER TYPE "GdalMetaDataStatic"
ADD ATTRIBUTE tile_origin "Coordinate2D";

ALTER TYPE "GdalMetadataNetCdfCf"
ADD ATTRIBUTE tile_origin "Coordinate2D";

ALTER TYPE "GdalMetaDataList"
ADD ATTRIBUTE tile_origin "Coordinate2D";
