-- Persist the per-file data of an `MultiDimensionalGdalSource` the same way
-- `MultiBandGdalSource` persists its tiles: in a table of rows, not inside the
-- dataset's meta data.
--
-- One row = one MD array file. `time_steps` holds one interval per z slice.
-- `time` holds the file's overall bounds so that row filtering can keep using
-- `time_interval_intersects`.

CREATE TYPE "MdAxisMappingDiscriminator" AS ENUM (
    'X',
    'Y',
    'Time',
    'Fixed'
);

CREATE TYPE "MdAxisMapping" AS (
    discriminant "MdAxisMappingDiscriminator",
    fixed_index bigint
);

CREATE TYPE "MdVariable" AS (
    name text,
    axis_mapping "MdAxisMapping" []
);

-- how the stored longitudes are presented: as they are, or 0..360° as
-- -180..180°
CREATE TYPE "MdPresentation" AS ENUM (
    'Raw',
    'Wrap180'
);

-- Dataset level description of an MD dataset: the result descriptor, the
-- variables (one per output band, with the axis roles of each variable)
-- and the properties that are constant across all of its files.
CREATE TYPE "GdalMdMetaData" AS (
    result_descriptor "RasterResultDescriptor",
    variables "MdVariable" [],
    presentation "MdPresentation",
    -- dataset-level TTL fallback, mirroring `GdalMultiBand.cache_ttl`
    cache_ttl int
);

ALTER TYPE "MetaDataDefinition"
ADD ATTRIBUTE gdal_md_meta_data "GdalMdMetaData";

CREATE TABLE dataset_md_tiles (
    id uuid NOT NULL PRIMARY KEY,
    -- rows go with their dataset
    dataset_id uuid NOT NULL REFERENCES datasets (id) ON DELETE CASCADE,
    time "TimeInterval" NOT NULL, -- noqa: references.keywords
    -- the raw footprint in the file's own grid; `presentation` is applied at
    -- read time
    bbox "SpatialPartition2D" NOT NULL,
    band oid NOT NULL,
    -- orders overlapping pieces of the same time step; the higher z_index wins
    z_index bigint NOT NULL,
    array_name text NOT NULL,
    array_group text,
    -- one interval per z slice, always populated
    time_steps "TimeInterval"[] NOT NULL,
    gdal_params "GdalDatasetParameters" NOT NULL
);

-- a row is one array of one file; a NULL group is the root group, like ''
CREATE UNIQUE INDEX dataset_md_tiles_unique_idx ON dataset_md_tiles (
    dataset_id,
    band,
    ((gdal_params).file_path),
    (COALESCE(array_group, '')),
    array_name
);

-- helper type for batch checking MD tile validity
CREATE TYPE "MdTileKey" AS (
    band oid,
    file_path text,
    array_group text,
    array_name text
);

-- helper type for batch inserting MD tiles
CREATE TYPE "MdTileEntry" AS (
    id uuid,
    dataset_id uuid,
    time "TimeInterval",
    bbox "SpatialPartition2D",
    band oid,
    z_index bigint,
    array_name text,
    array_group text,
    time_steps "TimeInterval" [],
    gdal_params "GdalDatasetParameters"
);
