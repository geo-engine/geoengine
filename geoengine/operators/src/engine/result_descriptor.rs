use crate::error::{
    Error, RasterBandNameMustNotBeEmpty, RasterBandNameTooLong, RasterBandNamesMustBeUnique,
};
use crate::util::Result;
use geoengine_datatypes::operations::reproject::ReprojectClipped;
use geoengine_datatypes::primitives::{
    AxisAlignedRectangle, BandSelection, BoundingBox2D, ColumnSelection, Coordinate2D,
    FeatureDataType, Measurement, PlotSeriesSelection, QueryAttributeSelection, QueryRectangle,
    RegularTimeDimension, SpatialPartition2D, SpatialResolution, TimeDimension, TimeInstance,
    TimeInterval, TimeStep,
};
use geoengine_datatypes::raster::{
    GeoTransform, GeoTransformAccess, Grid, GridBoundingBox2D, GridShape2D, GridShapeAccess,
    SpatialGridDefinition, TileOverlap, TileSize, TilingGrid, TilingStrategy,
};
use geoengine_datatypes::spatial_reference::CoordinateProjection;
use geoengine_datatypes::util::ByteSize;
use geoengine_datatypes::{
    collections::VectorDataType, raster::RasterDataType, spatial_reference::SpatialReferenceOption,
};
use postgres_types::{FromSql, IsNull, ToSql, Type};
use serde::{Deserialize, Deserializer, Serialize};
use snafu::ensure;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::ops::Index;

/// A descriptor that contains information about the query result, for instance, the data type
/// and spatial reference.
pub trait ResultDescriptor: Clone + Serialize {
    type DataType;
    type QueryRectangleSpatialBounds;
    type QueryRectangleAttributeSelection: QueryAttributeSelection;

    // Check the `query` against the `ResultDescriptor` and return `true` if the query is valid
    // and `false` if, e.g., invalid attributes are specified
    fn validate_query(
        &self,
        query: &QueryRectangle<
            Self::QueryRectangleSpatialBounds,
            Self::QueryRectangleAttributeSelection,
        >,
    ) -> Result<()>;

    /// Return the type-specific result data type
    fn data_type(&self) -> Self::DataType;

    /// Return the spatial reference of the result
    fn spatial_reference(&self) -> SpatialReferenceOption;

    /// Map one descriptor to another one
    #[must_use]
    fn map<F>(&self, f: F) -> Self
    where
        F: Fn(&Self) -> Self,
    {
        f(self)
    }

    /// Map one descriptor to another one by modifying only the spatial reference
    #[must_use]
    fn map_data_type<F>(&self, f: F) -> Self
    where
        F: Fn(&Self::DataType) -> Self::DataType;

    /// Map one descriptor to another one by modifying only the data type
    #[must_use]
    fn map_spatial_reference<F>(&self, f: F) -> Self
    where
        F: Fn(&SpatialReferenceOption) -> SpatialReferenceOption;

    /// Map one descriptor to another one by modifying only the time
    #[must_use]
    fn map_time<F>(&self, f: F) -> Self
    where
        F: Fn(&Option<TimeInterval>) -> Option<TimeInterval>;
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub enum SpatialGridDescriptorState {
    /// The spatial grid represents a native dataset
    Source,
    /// The spatial grid was created by merging two non equal spatial grids
    Merged,
}

impl SpatialGridDescriptorState {
    pub fn is_source(self) -> bool {
        self == SpatialGridDescriptorState::Source
    }

    pub fn is_derived(self) -> bool {
        !self.is_source()
    }
}

/// A `ResultDescriptor` for raster queries
#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpatialGridDescriptor {
    pub spatial_grid: SpatialGridDefinition,
    state: SpatialGridDescriptorState,
    /// A source dataset declares that every file has the power-of-two overview levels
    /// `2..=max_overview_level`; 1 declares that they have no overviews. `None`: unknown, GDAL
    /// chooses and may resample.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_overview_level: Option<NonZeroU32>,
    #[serde(default = "TileSize::default_512")]
    pub tile_size: TileSize,
    /// Overlap halo carried by every tile produced on this grid.
    ///
    /// Coverage and query intersection remain core-based. Like `tile_size`,
    /// this is runtime-only information and defaults to no overlap when
    /// deserialized from the database.
    #[serde(default)]
    pub overlap: TileOverlap,
}

impl SpatialGridDescriptor {
    pub fn new_source(spatial_grid_def: SpatialGridDefinition, tile_size: TileSize) -> Self {
        Self {
            spatial_grid: spatial_grid_def,
            state: SpatialGridDescriptorState::Source,
            max_overview_level: None,
            tile_size,
            overlap: TileOverlap::zero(),
        }
    }

    /// Declares the overview levels `2..=max_overview_level` of a source dataset.
    #[must_use]
    pub fn with_max_overview_level(self, max_overview_level: Option<NonZeroU32>) -> Self {
        Self {
            max_overview_level,
            ..self
        }
    }

    /// The largest declared overview level, see [`Self::with_max_overview_level`].
    pub fn max_overview_level(&self) -> Option<NonZeroU32> {
        self.max_overview_level
    }

    /// Keeps everything else, e.g. the declared overview levels.
    #[must_use]
    pub fn with_tile_size(self, tile_size: TileSize) -> Self {
        Self { tile_size, ..self }
    }

    pub fn source_from_parts(
        geo_transform: GeoTransform,
        grid_bounds: GridBoundingBox2D,
        tile_size: TileSize,
    ) -> Self {
        Self::new_source(
            SpatialGridDefinition::new(geo_transform, grid_bounds),
            tile_size,
        )
    }

    #[must_use]
    pub fn as_derived(self) -> Self {
        Self {
            state: SpatialGridDescriptorState::Merged,
            max_overview_level: None,
            ..self
        }
    }

    /// Set the tile overlap halo of this descriptor.
    ///
    /// Used by operators that produce overlapping tiles (e.g. `AddTileOverlap`).
    #[must_use]
    pub fn with_tile_overlap(self, overlap: TileOverlap) -> Self {
        Self { overlap, ..self }
    }

    /// The tile overlap halo of data produced on this grid.
    pub fn tile_overlap(&self) -> TileOverlap {
        self.overlap
    }

    /// Do tiles produced on this grid carry an overlap halo?
    pub fn has_tile_overlap(&self) -> bool {
        !self.overlap.is_zero()
    }
    #[must_use]
    /// Apply `map_fn` to the spatial grid definition.
    ///
    /// The mapped grid may change geometry (resolution, origin, bounds), which
    /// invalidates a previously declared tile overlap. The overlap is therefore
    /// reset to zero; operators that keep producing padded tiles on the mapped
    /// grid must set it explicitly afterwards.
    pub fn map<F: Fn(&SpatialGridDefinition) -> SpatialGridDefinition>(&self, map_fn: F) -> Self {
        Self {
            spatial_grid: map_fn(&self.spatial_grid),
            state: self.state,
            max_overview_level: None,
            tile_size: self.tile_size,
            overlap: TileOverlap::zero(),
        }
    }

    /// Same as [`SpatialGridDescriptor::map`], resetting the overlap as well.
    pub fn try_map<F: Fn(&SpatialGridDefinition) -> Result<SpatialGridDefinition>>(
        &self,
        map_fn: F,
    ) -> Result<Self> {
        Ok(Self {
            spatial_grid: map_fn(&self.spatial_grid)?,
            state: self.state,
            max_overview_level: None,
            tile_size: self.tile_size,
            overlap: TileOverlap::zero(),
        })
    }

    pub fn is_compatible_grid_generic<G: GeoTransformAccess>(&self, g: &G) -> bool {
        self.spatial_grid.is_compatible_grid_generic(g)
    }

    pub fn is_compatible_grid(&self, other: &Self) -> bool {
        self.is_compatible_grid_generic(&other.spatial_grid)
    }

    /// Do both grids produce the same tiles (same origin, pixel size, tile size and overlap)?
    /// Grid bounds may differ.
    pub fn has_same_tiling(&self, other: &Self) -> bool {
        self.geo_transform() == other.geo_transform()
            && self.tile_size == other.tile_size
            && self.overlap == other.overlap
    }

    /// Tiles are anchored at the grid's origin, so operations that move the origin
    /// (e.g. [`Self::replace_origin`]) move the tile anchor as well.
    pub fn tiling_grid_definition(&self) -> TilingGrid {
        TilingGrid::from_spatial_grid(self.spatial_grid, self.tile_size)
    }

    /// The tiling strategy producing tiles on this grid, including its overlap.
    pub fn tiling_strategy(&self) -> TilingStrategy {
        TilingStrategy::new_with_overlap(self.tile_size, self.geo_transform(), self.overlap)
    }

    pub fn is_source(&self) -> bool {
        self.state == SpatialGridDescriptorState::Source
    }

    pub fn source_spatial_grid_definition(&self) -> Option<SpatialGridDefinition> {
        match self.state {
            SpatialGridDescriptorState::Source => Some(self.spatial_grid),
            SpatialGridDescriptorState::Merged => None,
        }
    }

    pub fn derived_spatial_grid_definition(&self) -> Option<SpatialGridDefinition> {
        match self.state {
            SpatialGridDescriptorState::Merged => Some(self.spatial_grid),
            SpatialGridDescriptorState::Source => None,
        }
    }

    pub fn spatial_partition(&self) -> SpatialPartition2D {
        self.spatial_grid.spatial_partition()
    }

    pub fn geo_transform(&self) -> GeoTransform {
        self.spatial_grid.geo_transform
    }

    pub fn spatial_resolution(&self) -> SpatialResolution {
        self.spatial_grid.geo_transform.spatial_resolution()
    }

    pub fn grid_shape(&self) -> GridShape2D {
        self.spatial_grid.grid_bounds().grid_shape()
    }

    #[must_use]
    pub fn with_changed_resolution(&self, new_res: SpatialResolution) -> Self {
        self.map(|x| x.with_changed_resolution(new_res))
    }

    #[must_use]
    pub fn replace_origin(&self, new_origin: Coordinate2D) -> Self {
        self.map(|x| x.replace_origin(new_origin))
    }

    #[must_use]
    pub fn with_moved_origin_to_nearest_grid_edge(
        &self,
        new_origin_referece: Coordinate2D,
    ) -> Self {
        self.map(|x| x.with_moved_origin_to_nearest_grid_edge(new_origin_referece))
    }

    pub fn reproject_clipped<P: CoordinateProjection>(
        &self,
        projector: &P,
    ) -> Result<Option<Self>> {
        let projected = self.spatial_grid.reproject_clipped(projector)?;
        match projected {
            // reprojection changes the pixel grid: any overlap is invalid
            Some(p) => Ok(Some(Self {
                spatial_grid: p,
                state: SpatialGridDescriptorState::Merged,
                max_overview_level: None,
                tile_size: self.tile_size,
                overlap: TileOverlap::zero(),
            })),
            None => Ok(None),
        }
    }

    pub fn generate_coord_grid_pixel_center(&self) -> Grid<GridBoundingBox2D, Coordinate2D> {
        self.spatial_grid.generate_coord_grid_pixel_center()
    }

    #[must_use]
    pub fn spatial_bounds_to_compatible_spatial_grid(
        &self,
        spatial_partition: SpatialPartition2D,
    ) -> Self {
        self.map(|x| x.spatial_bounds_to_compatible_spatial_grid(spatial_partition))
    }

    pub fn intersection_with_tiling_grid(&self, tiling_grid: &TilingGrid) -> Option<Self> {
        let tiling_spatial_grid = tiling_grid.to_spatial_grid();
        let intersection = self.spatial_grid.intersection(&tiling_spatial_grid)?;

        if self.spatial_grid.grid_bounds == intersection.grid_bounds {
            return Some(Self {
                spatial_grid: intersection,
                ..*self
            });
        }

        // intersecting happens on the same pixel grid: cores and halos stay valid
        Some(Self {
            spatial_grid: intersection,
            state: SpatialGridDescriptorState::Merged,
            max_overview_level: None,
            tile_size: self.tile_size,
            overlap: self.overlap,
        })
    }

    pub fn as_parts(&self) -> (SpatialGridDescriptorState, SpatialGridDefinition, TileSize) {
        let SpatialGridDescriptor {
            spatial_grid,
            state,
            tile_size,
            ..
        } = *self;
        (state, spatial_grid, tile_size)
    }
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, ToSql, FromSql, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TimeDescriptor {
    pub bounds: Option<TimeInterval>,
    pub dimension: TimeDimension,
}

impl TimeDescriptor {
    /// Create a new `TimeDescriptor`
    pub fn new(bounds: Option<TimeInterval>, dimension: TimeDimension) -> Self {
        Self { bounds, dimension }
    }

    /// Create a new `TimeDescriptor` with an irregular time dimension
    pub fn new_irregular(bounds: Option<TimeInterval>) -> Self {
        Self {
            bounds,
            dimension: TimeDimension::Irregular,
        }
    }

    /// Create a new `TimeDescriptor` with a regular time dimension
    pub fn new_regular(bounds: Option<TimeInterval>, origin: TimeInstance, step: TimeStep) -> Self {
        Self {
            bounds,
            dimension: TimeDimension::Regular(RegularTimeDimension { origin, step }),
        }
    }

    /// Create a new `TimeDescriptor` with a regular time dimension and an epoch origin
    pub fn new_regular_with_epoch(bounds: Option<TimeInterval>, step: TimeStep) -> Self {
        Self {
            bounds,
            dimension: TimeDimension::Regular(RegularTimeDimension::new_with_epoch_origin(step)),
        }
    }

    /// Create a new `TimeDescriptor` with a regular time dimension and an origin at the start of the bounds
    pub fn new_regular_with_origin_at_start(bounds: TimeInterval, step: TimeStep) -> Self {
        Self {
            bounds: Some(bounds),
            dimension: TimeDimension::Regular(RegularTimeDimension {
                origin: bounds.start(),
                step,
            }),
        }
    }

    #[must_use]
    pub fn merge(&self, other: Self) -> Self {
        let bounds = match (self.bounds, other.bounds) {
            (Some(a), Some(b)) => Some(a.extend(&b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };

        let dimension = match (&self.dimension, other.dimension) {
            (TimeDimension::Irregular, _) | (_, TimeDimension::Irregular) => {
                TimeDimension::Irregular
            }
            (TimeDimension::Regular(a), TimeDimension::Regular(b)) => match a.merge(b) {
                Some(merged) => TimeDimension::Regular(merged),
                None => TimeDimension::Irregular,
            },
        };

        Self { bounds, dimension }
    }

    /// Is the time dimension regular?
    pub fn is_regular(&self) -> bool {
        self.dimension.is_regular()
    }

    fn map_time_bounds<F>(&self, f: F) -> Self
    where
        F: Fn(&Option<TimeInterval>) -> Option<TimeInterval>,
    {
        Self {
            bounds: f(&self.bounds),
            ..*self
        }
    }
}

/// A `ResultDescriptor` for raster queries
#[derive(Debug, Clone, Serialize, Deserialize, ToSql, FromSql, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RasterResultDescriptor {
    pub data_type: RasterDataType,
    pub spatial_reference: SpatialReferenceOption,
    pub time: TimeDescriptor,
    pub spatial_grid: SpatialGridDescriptor,
    pub bands: RasterBandDescriptors,
}

impl ResultDescriptor for RasterResultDescriptor {
    type DataType = RasterDataType;
    type QueryRectangleSpatialBounds = GridBoundingBox2D;
    type QueryRectangleAttributeSelection = BandSelection;

    fn data_type(&self) -> Self::DataType {
        self.data_type
    }

    fn spatial_reference(&self) -> SpatialReferenceOption {
        self.spatial_reference
    }

    fn map_data_type<F>(&self, f: F) -> Self
    where
        F: Fn(&Self::DataType) -> Self::DataType,
    {
        Self {
            data_type: f(&self.data_type),
            bands: self.bands.clone(),
            ..*self
        }
    }

    fn map_spatial_reference<F>(&self, f: F) -> Self
    where
        F: Fn(&SpatialReferenceOption) -> SpatialReferenceOption,
    {
        Self {
            spatial_reference: f(&self.spatial_reference),
            bands: self.bands.clone(),
            ..*self
        }
    }

    fn map_time<F>(&self, f: F) -> Self
    where
        F: Fn(&Option<TimeInterval>) -> Option<TimeInterval>,
    {
        Self {
            time: self.time.map_time_bounds(f), // FIXME: remove this extra function and use TimeDescriptor::map_time_bounds
            bands: self.bands.clone(),
            ..*self
        }
    }

    fn validate_query(
        &self,
        query: &QueryRectangle<
            Self::QueryRectangleSpatialBounds,
            Self::QueryRectangleAttributeSelection,
        >,
    ) -> Result<()> {
        for band in query.attributes().as_slice() {
            if *band as usize >= self.bands.len() {
                return Err(Error::BandDoesNotExist { band_idx: *band });
            }
        }

        Ok(())
    }
}

impl RasterResultDescriptor {
    /// create a new `RasterResultDescriptor`
    pub fn new(
        data_type: RasterDataType,
        spatial_reference: SpatialReferenceOption,
        time: TimeDescriptor,
        spatial_grid: SpatialGridDescriptor,
        bands: RasterBandDescriptors,
    ) -> Self {
        Self {
            data_type,
            spatial_reference,
            time,
            spatial_grid,
            bands,
        }
    }

    pub fn spatial_grid_descriptor(&self) -> &SpatialGridDescriptor {
        &self.spatial_grid
    }

    /// Returns tiling grid definition of the data.
    pub fn tiling_grid_definition(&self) -> TilingGrid {
        self.spatial_grid.tiling_grid_definition()
    }

    pub fn tiling_strategy(&self) -> TilingStrategy {
        self.spatial_grid.tiling_strategy()
    }

    pub fn spatial_bounds(&self) -> SpatialPartition2D {
        self.spatial_grid.spatial_partition()
    }

    pub fn with_datatype_and_num_bands(
        data_type: RasterDataType,
        num_bands: u32,
        pixel_bounds: GridBoundingBox2D,
        geo_transform: GeoTransform,
        time: TimeDescriptor,
    ) -> Self {
        Self {
            data_type,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            time,
            spatial_grid: SpatialGridDescriptor {
                spatial_grid: SpatialGridDefinition::new(geo_transform, pixel_bounds),
                state: SpatialGridDescriptorState::Source,
                max_overview_level: None,
                tile_size: TileSize::default_512(),
                overlap: TileOverlap::zero(),
            },
            bands: RasterBandDescriptors::new_multiple_bands(num_bands),
        }
    }

    pub fn replace_resolution(&mut self, resolution: SpatialResolution) {
        self.spatial_grid = self.spatial_grid.with_changed_resolution(resolution);
    }

    /// Reject overlapped input tiles for operators that cannot process them.
    ///
    /// Operators whose result depends on pixel multiplicity (counting,
    /// aggregation), that manage their own neighborhood margins, or that assume
    /// tiles match the tiling specification's core size must call this in
    /// `_initialize`. Overlap-aware operators may accept padded tiles instead.
    pub fn ensure_no_tile_overlap(&self, operator: &'static str) -> Result<()> {
        if self.spatial_grid.has_tile_overlap() {
            return Err(Error::OverlappingTilesNotSupported { operator });
        }
        Ok(())
    }
}

/// Checks shared by operators with multiple raster inputs.
pub mod multi_input {
    use super::*;

    /// Require all inputs to carry the same overlap halo.
    ///
    /// Pixel-local point-wise operators are safe for overlapping tiles as long
    /// as all inputs are padded identically: corresponding tiles then cover the
    /// same data window and combine element-wise without double counting.
    pub fn ensure_equal_tile_overlap(descriptors: &[&RasterResultDescriptor]) -> Result<()> {
        let Some((first, rest)) = descriptors.split_first() else {
            return Ok(());
        };
        let first_overlap = first.spatial_grid.tile_overlap();
        for descriptor in rest {
            let other = descriptor.spatial_grid.tile_overlap();
            if other != first_overlap {
                return Err(Error::UnequalTileOverlap {
                    a: first_overlap,
                    b: other,
                });
            }
        }
        Ok(())
    }
}

/// A `ResultDescriptor` for vector queries
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VectorResultDescriptor {
    pub data_type: VectorDataType,
    pub spatial_reference: SpatialReferenceOption,
    pub columns: HashMap<String, VectorColumnInfo>,
    pub time: Option<TimeInterval>,
    pub bbox: Option<BoundingBox2D>,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VectorColumnInfo {
    pub data_type: FeatureDataType,
    pub measurement: Measurement,
}

impl VectorResultDescriptor {
    /// Create a new `VectorResultDescriptor` by only modifying the columns
    #[must_use]
    pub fn map_columns<F>(&self, f: F) -> Self
    where
        F: Fn(&HashMap<String, VectorColumnInfo>) -> HashMap<String, VectorColumnInfo>,
    {
        Self {
            data_type: self.data_type,
            spatial_reference: self.spatial_reference,
            columns: f(&self.columns),
            ..*self
        }
    }

    pub fn column_data_type(&self, column: &str) -> Option<FeatureDataType> {
        self.columns.get(column).map(|c| c.data_type)
    }

    pub fn column_measurement(&self, column: &str) -> Option<&Measurement> {
        self.columns.get(column).map(|c| &c.measurement)
    }
}

impl ResultDescriptor for VectorResultDescriptor {
    type DataType = VectorDataType;
    type QueryRectangleSpatialBounds = BoundingBox2D;
    type QueryRectangleAttributeSelection = ColumnSelection;

    fn data_type(&self) -> Self::DataType {
        self.data_type
    }

    fn spatial_reference(&self) -> SpatialReferenceOption {
        self.spatial_reference
    }

    fn map_data_type<F>(&self, f: F) -> Self
    where
        F: Fn(&Self::DataType) -> Self::DataType,
    {
        Self {
            data_type: f(&self.data_type),
            spatial_reference: self.spatial_reference,
            columns: self.columns.clone(),
            ..*self
        }
    }

    fn map_spatial_reference<F>(&self, f: F) -> Self
    where
        F: Fn(&SpatialReferenceOption) -> SpatialReferenceOption,
    {
        Self {
            data_type: self.data_type,
            spatial_reference: f(&self.spatial_reference),
            columns: self.columns.clone(),
            ..*self
        }
    }

    fn map_time<F>(&self, f: F) -> Self
    where
        F: Fn(&Option<TimeInterval>) -> Option<TimeInterval>,
    {
        Self {
            time: f(&self.time),
            columns: self.columns.clone(),
            ..*self
        }
    }

    fn validate_query(
        &self,
        _query: &QueryRectangle<
            Self::QueryRectangleSpatialBounds,
            Self::QueryRectangleAttributeSelection,
        >,
    ) -> Result<()> {
        Ok(())
    }
}

/// A `ResultDescriptor` for plot queries
#[derive(Debug, Copy, Clone, PartialEq, Serialize, Deserialize, ToSql, FromSql)]
#[serde(rename_all = "camelCase")]
pub struct PlotResultDescriptor {
    pub spatial_reference: SpatialReferenceOption,
    pub time: Option<TimeInterval>,
    pub bbox: Option<BoundingBox2D>,
}

impl ResultDescriptor for PlotResultDescriptor {
    type DataType = (); // TODO: maybe distinguish between image, interactive plot, etc.
    type QueryRectangleSpatialBounds = BoundingBox2D;
    type QueryRectangleAttributeSelection = PlotSeriesSelection;

    fn data_type(&self) -> Self::DataType {}

    fn spatial_reference(&self) -> SpatialReferenceOption {
        self.spatial_reference
    }

    fn map_data_type<F>(&self, _f: F) -> Self
    where
        F: Fn(&Self::DataType) -> Self::DataType,
    {
        *self
    }

    fn map_spatial_reference<F>(&self, _f: F) -> Self
    where
        F: Fn(&SpatialReferenceOption) -> SpatialReferenceOption,
    {
        *self
    }

    fn map_time<F>(&self, f: F) -> Self
    where
        F: Fn(&Option<TimeInterval>) -> Option<TimeInterval>,
    {
        Self {
            time: f(&self.time),
            ..*self
        }
    }

    fn validate_query(
        &self,
        _query: &QueryRectangle<
            Self::QueryRectangleSpatialBounds,
            Self::QueryRectangleAttributeSelection,
        >,
    ) -> Result<()> {
        Ok(())
    }
}

// implementing `From` is possible here because we don't need any additional information, while we would need
// a measurement and a no data value to convert it into a `RasterResultDescriptor`
impl From<VectorResultDescriptor> for PlotResultDescriptor {
    fn from(descriptor: VectorResultDescriptor) -> Self {
        Self {
            spatial_reference: descriptor.spatial_reference,
            time: descriptor.time,
            bbox: descriptor.bbox,
        }
    }
}

// implementing `From` is possible here because we don't need any additional information, while we would need
// to know the `columns` to convert it into a `VectorResultDescriptor`
impl From<RasterResultDescriptor> for PlotResultDescriptor {
    fn from(descriptor: RasterResultDescriptor) -> Self {
        Self {
            spatial_reference: descriptor.spatial_reference,
            time: descriptor.time.bounds,
            // converting `SpatialPartition2D` to `BoundingBox2D` is ok here, because is makes the covered area only larger
            bbox: Some(descriptor.spatial_bounds().as_bbox()),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum TypedResultDescriptor {
    Plot(PlotResultDescriptor),
    Raster(RasterResultDescriptor),
    Vector(VectorResultDescriptor),
}

impl From<PlotResultDescriptor> for TypedResultDescriptor {
    fn from(value: PlotResultDescriptor) -> Self {
        Self::Plot(value)
    }
}

impl From<RasterResultDescriptor> for TypedResultDescriptor {
    fn from(value: RasterResultDescriptor) -> Self {
        Self::Raster(value)
    }
}

impl From<VectorResultDescriptor> for TypedResultDescriptor {
    fn from(value: VectorResultDescriptor) -> Self {
        Self::Vector(value)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RasterBandDescriptors(Vec<RasterBandDescriptor>);

impl RasterBandDescriptors {
    pub fn new(bands: Vec<RasterBandDescriptor>) -> Result<Self> {
        let mut names = HashSet::new();
        for value in &bands {
            ensure!(!value.name.is_empty(), RasterBandNameMustNotBeEmpty);
            ensure!(value.name.byte_size() <= 256, RasterBandNameTooLong);
            ensure!(
                names.insert(&value.name),
                RasterBandNamesMustBeUnique {
                    duplicate_key: value.name.clone()
                }
            );
        }

        Ok(Self(bands))
    }

    /// Convenience method to crate a single band result descriptor with no specific name and a unitless measurement for single band rasters
    pub fn new_single_band() -> Self {
        Self(vec![RasterBandDescriptor {
            name: "band".into(),
            measurement: Measurement::Unitless,
        }])
    }

    /// Convenience method to crate multipe band result descriptors with no specific name and a unitless measurement
    pub fn new_multiple_bands(num_bands: u32) -> Self {
        Self(
            (0..num_bands)
                .map(RasterBandDescriptor::new_unitless_with_idx)
                .collect(),
        )
    }

    pub fn bands(&self) -> &[RasterBandDescriptor] {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn count(&self) -> u32 {
        self.0.len() as u32
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> impl Iterator<Item = &RasterBandDescriptor> {
        self.0.iter()
    }

    pub fn into_vec(self) -> Vec<RasterBandDescriptor> {
        self.0
    }

    // Merge the bands of two descriptors into a new one, fails if there are duplicate names
    pub fn merge(&self, other: &Self) -> Result<Self> {
        let mut bands = self.0.clone();
        bands.extend(other.0.clone());
        Self::new(bands)
    }

    pub fn is_single(&self) -> bool {
        self.len() == 1
    }
}

impl TryFrom<Vec<RasterBandDescriptor>> for RasterBandDescriptors {
    type Error = Error;

    fn try_from(value: Vec<RasterBandDescriptor>) -> Result<Self, Self::Error> {
        RasterBandDescriptors::new(value)
    }
}

impl From<&RasterBandDescriptors> for BandSelection {
    fn from(value: &RasterBandDescriptors) -> Self {
        Self::new_unchecked((0..value.len() as u32).collect())
    }
}

impl Index<usize> for RasterBandDescriptors {
    type Output = RasterBandDescriptor;

    fn index(&self, index: usize) -> &Self::Output {
        &self.0[index]
    }
}

impl<'de> Deserialize<'de> for RasterBandDescriptors {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let vec = Vec::deserialize(deserializer)?;
        RasterBandDescriptors::new(vec).map_err(serde::de::Error::custom)
    }
}

impl<'a> FromSql<'a> for RasterBandDescriptors {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let vec = Vec::<RasterBandDescriptor>::from_sql(ty, raw)?;
        Ok(RasterBandDescriptors(vec))
    }

    fn accepts(ty: &Type) -> bool {
        <Vec<RasterBandDescriptor> as FromSql>::accepts(ty)
    }
}

impl ToSql for RasterBandDescriptors {
    fn to_sql(
        &self,
        ty: &Type,
        w: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        ToSql::to_sql(&self.0, ty, w)
    }

    fn accepts(ty: &Type) -> bool {
        <Vec<RasterBandDescriptor> as FromSql>::accepts(ty)
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        w: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        ToSql::to_sql_checked(&self.0, ty, w)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, ToSql, FromSql)]
pub struct RasterBandDescriptor {
    pub name: String,
    pub measurement: Measurement,
}

impl RasterBandDescriptor {
    pub fn new(name: String, measurement: Measurement) -> Self {
        Self { name, measurement }
    }

    pub fn new_unitless(name: String) -> Self {
        Self {
            name,
            measurement: Measurement::Unitless,
        }
    }

    pub fn new_unitless_with_idx(idx: u32) -> Self {
        Self {
            name: format!("band {idx}"),
            measurement: Measurement::Unitless,
        }
    }
}

mod db_types {
    use super::*;
    use crate::error::Error;
    use geoengine_datatypes::delegate_from_to_sql;
    use postgres_types::{FromSql, ToSql};

    #[derive(Debug, FromSql, ToSql)]
    #[postgres(name = "VectorColumnInfo")]
    pub struct VectorColumnInfoDbType {
        pub column: String,
        pub data_type: FeatureDataType,
        pub measurement: Measurement,
    }

    #[derive(Debug, FromSql, ToSql)]
    #[postgres(name = "VectorResultDescriptor")]
    pub struct VectorResultDescriptorDbType {
        pub data_type: VectorDataType,
        pub spatial_reference: SpatialReferenceOption,
        pub columns: Vec<VectorColumnInfoDbType>,
        pub time: Option<TimeInterval>,
        pub bbox: Option<BoundingBox2D>,
    }

    impl From<&VectorResultDescriptor> for VectorResultDescriptorDbType {
        fn from(result_descriptor: &VectorResultDescriptor) -> Self {
            Self {
                data_type: result_descriptor.data_type,
                spatial_reference: result_descriptor.spatial_reference,
                columns: result_descriptor
                    .columns
                    .iter()
                    .map(|(column, info)| VectorColumnInfoDbType {
                        column: column.clone(),
                        data_type: info.data_type,
                        measurement: info.measurement.clone(),
                    })
                    .collect(),
                time: result_descriptor.time,
                bbox: result_descriptor.bbox,
            }
        }
    }

    impl TryFrom<VectorResultDescriptorDbType> for VectorResultDescriptor {
        type Error = Error;

        fn try_from(result_descriptor: VectorResultDescriptorDbType) -> Result<Self, Self::Error> {
            Ok(Self {
                data_type: result_descriptor.data_type,
                spatial_reference: result_descriptor.spatial_reference,
                columns: result_descriptor
                    .columns
                    .into_iter()
                    .map(|info| {
                        (
                            info.column,
                            VectorColumnInfo {
                                data_type: info.data_type,
                                measurement: info.measurement,
                            },
                        )
                    })
                    .collect(),
                time: result_descriptor.time,
                bbox: result_descriptor.bbox,
            })
        }
    }

    #[derive(Debug, ToSql, FromSql)]
    #[postgres(name = "ResultDescriptor")]
    pub struct TypedResultDescriptorDbType {
        raster: Option<RasterResultDescriptor>,
        vector: Option<VectorResultDescriptor>,
        plot: Option<PlotResultDescriptor>,
    }

    impl From<&TypedResultDescriptor> for TypedResultDescriptorDbType {
        fn from(result_descriptor: &TypedResultDescriptor) -> Self {
            match result_descriptor {
                TypedResultDescriptor::Raster(raster) => Self {
                    raster: Some(raster.clone()),
                    vector: None,
                    plot: None,
                },
                TypedResultDescriptor::Vector(vector) => Self {
                    raster: None,
                    vector: Some(vector.clone()),
                    plot: None,
                },
                TypedResultDescriptor::Plot(plot) => Self {
                    raster: None,
                    vector: None,
                    plot: Some(*plot),
                },
            }
        }
    }

    impl TryFrom<TypedResultDescriptorDbType> for TypedResultDescriptor {
        type Error = Error;

        fn try_from(result_descriptor: TypedResultDescriptorDbType) -> Result<Self, Self::Error> {
            match result_descriptor {
                TypedResultDescriptorDbType {
                    raster: Some(raster),
                    vector: None,
                    plot: None,
                } => Ok(Self::Raster(raster)),
                TypedResultDescriptorDbType {
                    raster: None,
                    vector: Some(vector),
                    plot: None,
                } => Ok(Self::Vector(vector)),
                TypedResultDescriptorDbType {
                    raster: None,
                    vector: None,
                    plot: Some(plot),
                } => Ok(Self::Plot(plot)),
                _ => {
                    Err(geoengine_datatypes::error::Error::UnexpectedInvalidDbTypeConversion.into())
                }
            }
        }
    }

    #[derive(Debug, ToSql, FromSql)]
    #[postgres(name = "SpatialGridDescriptorState")]
    pub enum SpatialGridDescriptorStateDbType {
        /// The spatial grid represents the original data
        Source,
        /// The spatial grid was created by merging two non equal spatial grids
        Merged,
    }

    impl From<&SpatialGridDescriptorState> for SpatialGridDescriptorStateDbType {
        fn from(value: &SpatialGridDescriptorState) -> Self {
            match value {
                SpatialGridDescriptorState::Source => SpatialGridDescriptorStateDbType::Source,
                SpatialGridDescriptorState::Merged => SpatialGridDescriptorStateDbType::Merged,
            }
        }
    }

    impl From<SpatialGridDescriptorStateDbType> for SpatialGridDescriptorState {
        fn from(value: SpatialGridDescriptorStateDbType) -> Self {
            match value {
                SpatialGridDescriptorStateDbType::Source => SpatialGridDescriptorState::Source,
                SpatialGridDescriptorStateDbType::Merged => SpatialGridDescriptorState::Merged,
            }
        }
    }

    #[derive(Debug, ToSql, FromSql)]
    #[postgres(name = "SpatialGridDescriptor")]
    pub struct SpatialGridDescriptorDbType {
        state: SpatialGridDescriptorStateDbType,
        spatial_grid: SpatialGridDefinition,
        max_overview_level: Option<i32>,
    }

    impl From<&SpatialGridDescriptor> for SpatialGridDescriptorDbType {
        fn from(value: &SpatialGridDescriptor) -> Self {
            Self {
                spatial_grid: value.spatial_grid,
                state: SpatialGridDescriptorStateDbType::from(&value.state),
                max_overview_level: value
                    .max_overview_level
                    .map(|level| i32::try_from(level.get()).unwrap_or(i32::MAX)),
            }
        }
    }

    impl From<SpatialGridDescriptorDbType> for SpatialGridDescriptor {
        fn from(value: SpatialGridDescriptorDbType) -> Self {
            Self {
                spatial_grid: value.spatial_grid,
                state: SpatialGridDescriptorState::from(value.state),
                max_overview_level: value
                    .max_overview_level
                    .and_then(|level| u32::try_from(level).ok())
                    .and_then(NonZeroU32::new),
                tile_size: TileSize::default_512(), // runtime-only; sources overwrite this
                overlap: TileOverlap::zero(),       // runtime-only; operators overwrite this
            }
        }
    }

    delegate_from_to_sql!(SpatialGridDescriptor, SpatialGridDescriptorDbType);
    delegate_from_to_sql!(VectorResultDescriptor, VectorResultDescriptorDbType);
    delegate_from_to_sql!(TypedResultDescriptor, TypedResultDescriptorDbType);
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::raster::TileIdx;
    use geoengine_datatypes::spatial_reference::SpatialReference;
    use serde_json::json;

    #[test]
    fn map_vector_descriptor() {
        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let columns = {
            let mut columns = HashMap::with_capacity(1);
            columns.insert(
                "foo".to_string(),
                VectorColumnInfo {
                    data_type: FeatureDataType::Float,
                    measurement: Measurement::continuous("bar".into(), None),
                },
            );
            columns
        };

        let descriptor = descriptor
            .map_data_type(|_d| VectorDataType::MultiPoint)
            .map_spatial_reference(|_sref| SpatialReference::epsg_4326().into())
            .map_columns(|_cols| columns.clone());

        assert_eq!(
            descriptor,
            VectorResultDescriptor {
                data_type: VectorDataType::MultiPoint,
                spatial_reference: SpatialReference::epsg_4326().into(),
                columns,
                time: None,
                bbox: None,
            }
        );
    }

    #[test]
    fn moving_the_origin_moves_the_tile_anchor() {
        let descriptor = SpatialGridDescriptor::source_from_parts(
            GeoTransform::new_unchecked((0., 0.).into(), 1., -1.),
            GridBoundingBox2D::new([0, 0], [9, 9]).unwrap(),
            TileSize::new_unchecked(4, 4),
        );
        let moved = descriptor.replace_origin((2., -2.).into());

        let tiling = moved.tiling_strategy();
        assert_eq!(tiling.geo_transform.origin_coordinate, (2., -2.).into());
        assert_eq!(
            tiling.tile_idx_to_spatial(TileIdx::new_y_x(0, 0)),
            (2., -2.).into()
        );
    }

    #[test]
    fn same_tiling_ignores_grid_bounds() {
        let grid = |origin: (f64, f64), max: isize, tile_size| {
            SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked(origin.into(), 1., -1.),
                GridBoundingBox2D::new([0, 0], [max, max]).unwrap(),
                tile_size,
            )
        };
        let tile_size = TileSize::new_unchecked(4, 4);

        assert!(grid((0., 0.), 9, tile_size).has_same_tiling(&grid((0., 0.), 3, tile_size)));
        assert!(!grid((0., 0.), 9, tile_size).has_same_tiling(&grid((1., 0.), 9, tile_size)));
        assert!(!grid((0., 0.), 9, tile_size).has_same_tiling(&grid(
            (0., 0.),
            9,
            TileSize::new_unchecked(2, 2)
        )));
    }

    #[test]
    fn it_checks_duplicate_bands() {
        assert!(
            RasterBandDescriptors::new(vec![
                RasterBandDescriptor::new("foo".into(), Measurement::Unitless),
                RasterBandDescriptor::new("bar".into(), Measurement::Unitless),
            ])
            .is_ok()
        );

        assert!(
            RasterBandDescriptors::new(vec![
                RasterBandDescriptor::new("foo".into(), Measurement::Unitless),
                RasterBandDescriptor::new("bar".into(), Measurement::Unitless),
                RasterBandDescriptor::new("foo".into(), Measurement::Unitless),
            ])
            .is_err()
        );
    }

    #[test]
    fn it_merges_band_descriptors() {
        assert_eq!(
            RasterBandDescriptors::new(vec![
                RasterBandDescriptor::new("foo".into(), Measurement::Unitless),
                RasterBandDescriptor::new("bar".into(), Measurement::Unitless),
            ])
            .unwrap()
            .merge(
                &RasterBandDescriptors::new(vec![
                    RasterBandDescriptor::new("baz".into(), Measurement::Unitless),
                    RasterBandDescriptor::new("bla".into(), Measurement::Unitless),
                ])
                .unwrap()
            )
            .unwrap(),
            RasterBandDescriptors::new(vec![
                RasterBandDescriptor::new("foo".into(), Measurement::Unitless),
                RasterBandDescriptor::new("bar".into(), Measurement::Unitless),
                RasterBandDescriptor::new("baz".into(), Measurement::Unitless),
                RasterBandDescriptor::new("bla".into(), Measurement::Unitless),
            ])
            .unwrap()
        );
    }

    #[test]
    fn it_checks_duplicates_while_deserializing_band_descriptors() {
        assert_eq!(
            serde_json::from_value::<RasterBandDescriptors>(json!([{
                "name": "foo",
                "measurement": {
                    "type": "unitless"
                }
            },{
                "name": "bar",
                "measurement": {
                    "type": "unitless"
                }
            }]))
            .unwrap(),
            RasterBandDescriptors::new(vec![
                RasterBandDescriptor::new("foo".into(), Measurement::Unitless),
                RasterBandDescriptor::new("bar".into(), Measurement::Unitless),
            ])
            .unwrap()
        );

        assert!(
            serde_json::from_value::<RasterBandDescriptors>(json!([{
                "name": "foo",
                "measurement": {
                    "type": "unitless"
                }
            },{
                "name": "foo",
                "measurement": {
                    "type": "unitless"
                }
            }]))
            .is_err()
        );
    }
}
