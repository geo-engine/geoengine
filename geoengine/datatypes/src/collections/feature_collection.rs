use arrow::datatypes::{DataType, Date64Type, Field, Fields, Float64Type, Int64Type};
use arrow::error::ArrowError;
use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, ListArray, StructArray, as_boolean_array,
        as_primitive_array, as_string_array,
    },
    buffer::Buffer,
};
use arrow_array::{Date64Array, Float64Array, Int64Array, Scalar, StringArray};
use rayon::iter::plumbing::Producer;
use serde::{Deserialize, Serialize};
use serde_json::Map;
use snafu::{ResultExt, ensure};

use std::collections::hash_map;
use std::collections::{HashMap, HashSet};
use std::convert::TryFrom;
use std::marker::PhantomData;
use std::ops::{Bound, RangeBounds};
use std::rc::Rc;
use std::sync::Arc;
use std::{mem, slice};

use crate::primitives::CacheHint;
use crate::primitives::{BoolDataRef, Coordinate2D, DateTimeDataRef, TimeInstance};
use crate::primitives::{
    CategoryDataRef, FeatureData, FeatureDataRef, FeatureDataType, FeatureDataValue, FloatDataRef,
    Geometry, IntDataRef, TextDataRef, TimeInterval,
};
use crate::util::Result;
use crate::util::arrow::{ArrowTyped, downcast_array};
use crate::util::helpers::SomeIter;
use crate::{
    collections::{FeatureCollectionError, IntoGeometryOptionsIterator},
    spatial_reference::CoordinateProjection,
};
use crate::{
    collections::{IntoGeometryIterator, VectorDataType, VectorDataTyped, error},
    operations::reproject::Reproject,
};
use std::iter::FromIterator;

use super::{GeometryCollection, geo_feature_collection::ReplaceRawArrayCoords};

#[allow(clippy::unsafe_derive_deserialize)]
#[derive(Debug, Deserialize, Serialize)]
#[serde(
    rename_all = "camelCase",
    try_from = "table_serde::SerializedFeatureCollection",
    bound(deserialize = "CollectionType: Geometry + ArrowTyped")
)]
pub struct FeatureCollection<CollectionType> {
    #[serde(serialize_with = "table_serde::serialize")]
    pub(super) table: StructArray,

    // TODO: make it a `CoW`?
    pub(super) types: HashMap<String, FeatureDataType>,

    #[serde(skip)]
    collection_type: PhantomData<CollectionType>,

    pub cache_hint: CacheHint,
}

impl<CollectionType> FeatureCollection<CollectionType> {
    /// Reserved name for geometry column
    pub const GEOMETRY_COLUMN_NAME: &'static str = "__geometry";

    /// Reserved name for time column
    pub const TIME_COLUMN_NAME: &'static str = "__time";

    /// Create a `FeatureCollection` by populating its internal fields
    /// This provides no checks for validity.
    pub(super) fn new_from_internals(
        table: StructArray,
        types: HashMap<String, FeatureDataType>,
        cache_hint: CacheHint,
    ) -> Self {
        Self {
            table,
            types,
            collection_type: Default::default(),
            cache_hint,
        }
    }
}

/// Assembles the table of a feature collection from its `fields` and their `arrays`.
pub(super) fn new_table(
    fields: impl Into<Fields>,
    arrays: Vec<ArrayRef>,
) -> Result<StructArray, error::FeatureCollectionError> {
    let fields = fields.into();
    StructArray::try_new(fields.clone(), arrays, None).with_context(|_| error::CreateTable {
        columns: column_names(&fields),
    })
}

/// The names of `fields`, for error messages.
pub(super) fn column_names(fields: &Fields) -> Vec<String> {
    fields.iter().map(|field| field.name().clone()).collect()
}

impl<CollectionType> AsRef<FeatureCollection<CollectionType>>
    for FeatureCollection<CollectionType>
{
    fn as_ref(&self) -> &FeatureCollection<CollectionType> {
        self
    }
}

#[derive(Debug, Clone)]
pub struct FeatureCollectionInternals<G> {
    pub table: StructArray,
    pub types: HashMap<String, FeatureDataType>,
    pub collection_type: PhantomData<G>,
    pub cache_hint: CacheHint,
}

impl<G> From<FeatureCollectionInternals<G>> for FeatureCollection<G> {
    fn from(internals: FeatureCollectionInternals<G>) -> FeatureCollection<G> {
        FeatureCollection {
            table: internals.table,
            types: internals.types,
            collection_type: internals.collection_type,
            cache_hint: internals.cache_hint,
        }
    }
}

impl<G> From<FeatureCollection<G>> for FeatureCollectionInternals<G> {
    fn from(collection: FeatureCollection<G>) -> FeatureCollectionInternals<G> {
        FeatureCollectionInternals {
            table: collection.table,
            types: collection.types,
            collection_type: collection.collection_type,
            cache_hint: collection.cache_hint,
        }
    }
}

/// A trait for common feature collection modifications that are independent of the geometry type
pub trait FeatureCollectionModifications {
    type Output;

    /// Filters the feature collection by copying the data into a new feature collection
    ///
    /// # Errors
    ///
    /// This method fails if the `mask`'s length does not equal the length of the feature collection
    ///
    fn filter<M>(&self, mask: M) -> Result<Self::Output>
    where
        M: FilterArray;

    /// Creates a copy of the collection with an additional column
    ///
    /// # Errors
    ///
    /// Adding a column fails if the column does already exist or the length does not match the length of the collection
    ///
    fn add_column(&self, new_column_name: &str, data: FeatureData) -> Result<Self::Output> {
        self.add_columns(&[(new_column_name, data)])
    }

    /// Creates a copy of the collection with additional columns
    ///
    /// # Errors
    ///
    /// Adding columns fails if any column does already exist or the lengths do not match the length of the collection
    ///
    fn add_columns(&self, new_columns: &[(&str, FeatureData)]) -> Result<Self::Output>;

    /// Removes a column and returns an updated collection
    ///
    /// # Errors
    ///
    /// Removing a column fails if the column does not exist (or is reserved, e.g., the geometry column)
    ///
    fn remove_column(&self, column_name: &str) -> Result<Self::Output> {
        self.remove_columns(&[column_name])
    }

    /// Removes columns and returns an updated collection
    ///
    /// # Errors
    ///
    /// Removing columns fails if any column does not exist (or is reserved, e.g., the geometry column)
    ///
    fn remove_columns(&self, removed_column_names: &[&str]) -> Result<Self::Output>;

    /// Filter a column by one or more ranges.
    /// If `keep_nulls` is false, then all nulls will be discarded.
    fn column_range_filter<R>(
        &self,
        column: &str,
        ranges: &[R],
        keep_nulls: bool,
    ) -> Result<Self::Output>
    where
        R: RangeBounds<FeatureDataValue>;

    /// Appends a collection to another one
    ///
    /// # Errors
    ///
    /// This method fails if the columns do not match
    ///
    fn append(&self, other: &Self) -> Result<Self::Output>;

    /// Rename column `old_column_name` to `new_column_name`.
    fn rename_column(&self, old_column_name: &str, new_column_name: &str) -> Result<Self::Output> {
        self.rename_columns(&[(old_column_name, new_column_name)])
    }

    /// Rename selected columns with (from, to) tuples.
    fn rename_columns<S1, S2>(&self, renamings: &[(S1, S2)]) -> Result<Self::Output>
    where
        S1: AsRef<str>,
        S2: AsRef<str>;

    /// Sorts the features in this collection by their timestamps ascending.
    fn sort_by_time_asc(&self) -> Result<Self::Output>;

    /// Replaces the current time intervals and returns an updated collection.
    fn replace_time(&self, time_intervals: &[TimeInterval]) -> Result<Self::Output>;
}

impl<CollectionType> FeatureCollectionModifications for FeatureCollection<CollectionType>
where
    CollectionType: Geometry + ArrowTyped,
{
    type Output = Self;

    fn filter<M>(&self, mask: M) -> Result<Self::Output>
    where
        M: FilterArray,
    {
        ensure!(
            mask.len() == self.table.len(),
            error::UnmatchedLength {
                a: mask.len(),
                b: self.table.len(),
            }
        );

        let filter_array: arrow::array::BooleanArray = mask.into();

        // TODO: use filter directly on struct array when it is implemented

        let arrow::datatypes::DataType::Struct(columns) = self.table.data_type() else {
            unreachable!("`table` field must be a struct")
        };

        let mut filtered_data = Vec::<ArrayRef>::with_capacity(columns.len());

        for (column, array) in columns.iter().zip(self.table.columns()) {
            let filter = || -> Result<ArrayRef, ArrowError> {
                Ok(match column.name().as_str() {
                    Self::GEOMETRY_COLUMN_NAME => Arc::new(CollectionType::filter(
                        downcast_array(array),
                        &filter_array,
                    )?),
                    Self::TIME_COLUMN_NAME => {
                        Arc::new(TimeInterval::filter(downcast_array(array), &filter_array)?)
                    }
                    _ => arrow::compute::filter(array.as_ref(), &filter_array)?,
                })
            };
            let column = column.name();
            filtered_data.push(filter().context(error::FilterColumn { column })?);
        }

        Ok(Self::new_from_internals(
            new_table(columns.clone(), filtered_data)?,
            self.types.clone(),
            self.cache_hint,
        ))
    }

    fn add_columns(&self, new_columns: &[(&str, FeatureData)]) -> Result<Self::Output> {
        for &(new_column_name, ref data) in new_columns {
            ensure!(
                !Self::is_reserved_name(new_column_name)
                    && self.table.column_by_name(new_column_name).is_none(),
                error::ColumnAlreadyExists {
                    name: new_column_name.to_string(),
                }
            );

            ensure!(
                data.len() == self.table.len(),
                error::UnmatchedLength {
                    a: self.table.len(),
                    b: data.len(),
                }
            );
        }

        let number_of_old_columns = self.table.num_columns();
        let number_of_new_columns = new_columns.len();

        let mut columns = Vec::<arrow::datatypes::Field>::with_capacity(
            number_of_old_columns + number_of_new_columns,
        );
        let mut column_values = Vec::<arrow::array::ArrayRef>::with_capacity(
            number_of_old_columns + number_of_new_columns,
        );

        // copy geometry data if feature collection is geo collection
        if CollectionType::IS_GEOMETRY {
            columns.push(arrow::datatypes::Field::new(
                Self::GEOMETRY_COLUMN_NAME,
                CollectionType::arrow_data_type(),
                false,
            ));
            column_values.push(
                self.table
                    .column_by_name(Self::GEOMETRY_COLUMN_NAME)
                    .expect("The geometry column should have been added during creation of the collection")
                    .clone(),
            );
        }

        // copy time data
        columns.push(arrow::datatypes::Field::new(
            Self::TIME_COLUMN_NAME,
            TimeInterval::arrow_data_type(),
            false,
        ));
        column_values.push(
            self.table
                .column_by_name(Self::TIME_COLUMN_NAME)
                .expect("The time column should have been added during creation of the collection")
                .clone(),
        );

        // copy attribute data
        for (column_name, column_type) in &self.types {
            columns.push(arrow::datatypes::Field::new(
                column_name,
                column_type.arrow_data_type(),
                column_type.nullable(),
            ));
            column_values.push(
                self.table
                    .column_by_name(column_name)
                    .expect("The attribute column should exist because the `types` are kept in sync with the `table`")
                    .clone(),
            );
        }

        // create new type map
        let mut types = self.types.clone();

        // append new columns
        for &(new_column_name, ref data) in new_columns {
            columns.push(arrow::datatypes::Field::new(
                new_column_name,
                data.arrow_data_type(),
                data.nullable(),
            ));
            column_values.push(data.arrow_builder().finish());

            types.insert(
                new_column_name.to_string(),
                crate::primitives::FeatureDataType::from(data),
            );
        }

        Ok(Self::new_from_internals(
            new_table(columns, column_values)?,
            types,
            self.cache_hint,
        ))
    }

    fn remove_columns(&self, removed_column_names: &[&str]) -> Result<Self::Output> {
        for &removed_column_name in removed_column_names {
            ensure!(
                !Self::is_reserved_name(removed_column_name),
                error::CannotAccessReservedColumn {
                    name: removed_column_name.to_string(),
                }
            );
            ensure!(
                self.table.column_by_name(removed_column_name).is_some(),
                error::ColumnDoesNotExist {
                    name: removed_column_name.to_string(),
                }
            );
        }

        let number_of_old_columns = self.table.num_columns();
        let number_of_removed_columns = 1;

        let mut columns = Vec::<arrow::datatypes::Field>::with_capacity(
            number_of_old_columns - number_of_removed_columns,
        );
        let mut column_values = Vec::<arrow::array::ArrayRef>::with_capacity(
            number_of_old_columns - number_of_removed_columns,
        );
        let mut types = HashMap::<String, FeatureDataType>::with_capacity(
            number_of_old_columns - number_of_removed_columns,
        );

        // copy geometry data if feature collection is geo collection
        if CollectionType::IS_GEOMETRY {
            columns.push(arrow::datatypes::Field::new(
                Self::GEOMETRY_COLUMN_NAME,
                CollectionType::arrow_data_type(),
                false,
            ));
            column_values.push(
                self.table
                    .column_by_name(Self::GEOMETRY_COLUMN_NAME)
                    .expect("The geometry column should have been added during creation of the collection")
                    .clone(),
            );
        }

        // copy time data
        columns.push(arrow::datatypes::Field::new(
            Self::TIME_COLUMN_NAME,
            TimeInterval::arrow_data_type(),
            false,
        ));
        column_values.push(
            self.table
                .column_by_name(Self::TIME_COLUMN_NAME)
                .expect("The time column should have been added during creation of the collection")
                .clone(),
        );

        // copy remaining attribute data
        let removed_name_set: HashSet<&str> = removed_column_names.iter().copied().collect();
        for (column_name, column_type) in &self.types {
            if removed_name_set.contains(column_name.as_str()) {
                continue;
            }

            columns.push(arrow::datatypes::Field::new(
                column_name,
                column_type.arrow_data_type(),
                column_type.nullable(),
            ));
            column_values.push(
                self.table
                    .column_by_name(column_name)
                    .expect("The attribute column should exist because the `types` are kept in sync with the `table`")
                    .clone(),
            );

            types.insert(column_name.clone(), self.types[column_name]);
        }

        Ok(Self::new_from_internals(
            new_table(columns, column_values)?,
            types,
            self.cache_hint,
        ))
    }

    fn column_range_filter<R>(
        &self,
        column: &str,
        ranges: &[R],
        keep_nulls: bool,
    ) -> Result<Self::Output>
    where
        R: RangeBounds<FeatureDataValue>,
    {
        let column_type = self.types.get(column);
        ensure!(
            column_type.is_some(),
            error::ColumnDoesNotExist {
                name: column.to_string()
            }
        );

        let array = self
            .table
            .column_by_name(column)
            .expect("checked by ensure");
        let column_type = column_type.expect("checked by ensure");

        let mut filter_array = None;

        match column_type {
            FeatureDataType::Float => {
                apply_filters::<Scalar<Float64Array>, _, _>(
                    as_primitive_array::<Float64Type>(array),
                    &mut filter_array,
                    ranges,
                    column,
                )?;
            }
            FeatureDataType::Int => {
                apply_filters::<Scalar<Int64Array>, _, _>(
                    as_primitive_array::<Int64Type>(array),
                    &mut filter_array,
                    ranges,
                    column,
                )?;
            }
            FeatureDataType::Text => {
                apply_filters::<Scalar<StringArray>, _, _>(
                    as_string_array(array),
                    &mut filter_array,
                    ranges,
                    column,
                )?;
            }
            FeatureDataType::Bool => {
                apply_filters::<Scalar<BooleanArray>, _, _>(
                    as_boolean_array(array),
                    &mut filter_array,
                    ranges,
                    column,
                )?;
            }
            FeatureDataType::DateTime => {
                apply_filters::<Scalar<Date64Array>, _, _>(
                    as_primitive_array::<Date64Type>(array),
                    &mut filter_array,
                    ranges,
                    column,
                )?;
            }
            FeatureDataType::Category => {
                return Err(error::FeatureCollectionError::WrongDataType.into());
            }
        }

        ensure!(filter_array.is_some(), error::EmptyPredicate);
        let mut filter_array = filter_array.expect("checked by ensure");

        if keep_nulls && array.null_count() > 0 {
            filter_array = or_null(&filter_array, array.as_ref())
                .context(error::EvaluateRangeFilter { column })?;
        }

        self.filter(filter_array)
    }

    fn append(&self, other: &Self) -> Result<Self::Output> {
        ensure!(
            self.types == other.types,
            error::UnmatchedSchema {
                a: self.types.keys().cloned().collect::<Vec<String>>(),
                b: other.types.keys().cloned().collect::<Vec<String>>(),
            }
        );

        let DataType::Struct(columns) = self.table.data_type() else {
            unreachable!("`tables` field must be a struct")
        };

        let mut new_data = Vec::<ArrayRef>::with_capacity(columns.len());

        // concat data column by column
        for (column, array_a) in columns.iter().zip(self.table.columns()) {
            let array_b = other
                .table
                .column_by_name(column.name())
                .expect("column must occur in both collections");

            let concat = || -> Result<ArrayRef, ArrowError> {
                Ok(match column.name().as_str() {
                    Self::GEOMETRY_COLUMN_NAME => Arc::new(CollectionType::concat(
                        downcast_array(array_a),
                        downcast_array(array_b),
                    )?),
                    Self::TIME_COLUMN_NAME => Arc::new(TimeInterval::concat(
                        downcast_array(array_a),
                        downcast_array(array_b),
                    )?),
                    _ => arrow::compute::concat(&[array_a.as_ref(), array_b.as_ref()])?,
                })
            };
            let column = column.name();
            new_data.push(concat().context(error::ConcatenateColumn { column })?);
        }

        Ok(Self::new_from_internals(
            new_table(columns.clone(), new_data)?,
            self.types.clone(),
            self.cache_hint.merged(&other.cache_hint),
        ))
    }

    fn rename_columns<S1, S2>(&self, renamings: &[(S1, S2)]) -> Result<Self::Output>
    where
        S1: AsRef<str>,
        S2: AsRef<str>,
    {
        let mut rename_map: HashMap<&str, &str> = HashMap::with_capacity(renamings.len());
        let mut value_set: HashSet<&str> = HashSet::with_capacity(renamings.len());

        for (old_column_name, new_column_name) in renamings {
            let old_column_name = old_column_name.as_ref();
            let new_column_name = new_column_name.as_ref();

            ensure!(
                !Self::is_reserved_name(new_column_name),
                error::CannotAccessReservedColumn {
                    name: new_column_name.to_string(),
                }
            );
            ensure!(
                self.table.column_by_name(old_column_name).is_some(),
                error::ColumnDoesNotExist {
                    name: old_column_name.to_string(),
                }
            );
            ensure!(
                self.table.column_by_name(new_column_name).is_none(),
                error::ColumnAlreadyExists {
                    name: new_column_name.to_string(),
                }
            );

            if let Some(duplicate) = rename_map.insert(old_column_name, new_column_name) {
                return Err(FeatureCollectionError::ColumnDuplicate {
                    name: duplicate.to_string(),
                }
                .into());
            }

            if !value_set.insert(new_column_name) {
                return Err(FeatureCollectionError::ColumnDuplicate {
                    name: new_column_name.to_string(),
                }
                .into());
            }
        }

        let mut columns = Vec::<arrow::datatypes::Field>::with_capacity(self.table.num_columns());
        let mut column_values =
            Vec::<arrow::array::ArrayRef>::with_capacity(self.table.num_columns());
        let mut types = HashMap::<String, FeatureDataType>::with_capacity(self.table.num_columns());

        // copy geometry data if feature collection is geo collection
        if CollectionType::IS_GEOMETRY {
            columns.push(arrow::datatypes::Field::new(
                Self::GEOMETRY_COLUMN_NAME,
                CollectionType::arrow_data_type(),
                false,
            ));
            column_values.push(
                self.table
                    .column_by_name(Self::GEOMETRY_COLUMN_NAME)
                    .expect("The geometry column should have been added during creation of the collection")
                    .clone(),
            );
        }

        // copy time data
        columns.push(arrow::datatypes::Field::new(
            Self::TIME_COLUMN_NAME,
            TimeInterval::arrow_data_type(),
            false,
        ));
        column_values.push(
            self.table
                .column_by_name(Self::TIME_COLUMN_NAME)
                .expect("The time column should have been added during creation of the collection")
                .clone(),
        );

        // copy remaining attribute data
        for (old_column_name, column_type) in &self.types {
            let new_column_name: &str = rename_map
                .get(&old_column_name.as_str())
                .unwrap_or(&old_column_name.as_str());

            columns.push(arrow::datatypes::Field::new(
                new_column_name,
                column_type.arrow_data_type(),
                column_type.nullable(),
            ));
            column_values.push(
                self.table
                    .column_by_name(old_column_name)
                    .expect("The attribute column should exist because the `types` are kept in sync with the `table`")
                    .clone(),
            );

            types.insert(new_column_name.to_string(), self.types[old_column_name]);
        }

        Ok(Self::new_from_internals(
            new_table(columns, column_values)?,
            types,
            self.cache_hint,
        ))
    }

    #[allow(clippy::too_many_lines)]
    fn sort_by_time_asc(&self) -> Result<Self::Output> {
        let time_column = self
            .table
            .column_by_name(Self::TIME_COLUMN_NAME)
            .expect("should exist");

        let sort_options = Some(arrow::compute::SortOptions {
            descending: false,
            nulls_first: false,
        });

        let sort = || {
            let sort_indices = arrow::compute::sort_to_indices(time_column, sort_options, None)?;
            arrow::compute::take(&self.table, &sort_indices, None)
        };
        let table_ref = sort().context(error::SortByTime)?;

        let table = StructArray::from(table_ref.into_data());

        Ok(Self::new_from_internals(
            table,
            self.types.clone(),
            self.cache_hint,
        ))
    }

    fn replace_time(&self, time_intervals: &[TimeInterval]) -> Result<Self::Output> {
        let mut time_intervals_builder = TimeInterval::arrow_builder(time_intervals.len());

        for time_interval in time_intervals {
            let date_builder = time_intervals_builder.values();
            date_builder.append_value(time_interval.start().inner());
            date_builder.append_value(time_interval.end().inner());
            time_intervals_builder.append(true);
        }

        let time_intervals = time_intervals_builder.finish();

        let mut columns = Vec::<arrow::datatypes::Field>::with_capacity(self.table.num_columns());
        let mut column_values =
            Vec::<arrow::array::ArrayRef>::with_capacity(self.table.num_columns());

        // copy geometry data if feature collection is geo collection
        if CollectionType::IS_GEOMETRY {
            columns.push(arrow::datatypes::Field::new(
                Self::GEOMETRY_COLUMN_NAME,
                CollectionType::arrow_data_type(),
                false,
            ));
            column_values.push(
                self.table
                    .column_by_name(Self::GEOMETRY_COLUMN_NAME)
                    .expect("There should exist a geometry column")
                    .clone(),
            );
        }

        // copy time data
        columns.push(arrow::datatypes::Field::new(
            Self::TIME_COLUMN_NAME,
            TimeInterval::arrow_data_type(),
            false,
        ));
        column_values.push(Arc::new(time_intervals));

        // copy remaining attribute data
        for (column_name, column_type) in &self.types {
            columns.push(arrow::datatypes::Field::new(
                column_name,
                column_type.arrow_data_type(),
                column_type.nullable(),
            ));
            column_values.push(
                self.table
                    .column_by_name(column_name)
                    .expect("The attribute column should exist")
                    .clone(),
            );
        }

        Ok(Self::new_from_internals(
            new_table(columns, column_values)?,
            self.types.clone(),
            self.cache_hint,
        ))
    }
}

/// A trait for common feature collection information
pub trait FeatureCollectionInfos {
    /// Returns the number of features
    fn len(&self) -> usize;

    /// Returns whether the feature collection contains no features
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns whether this feature collection is simple, i.e., contains no multi-types
    fn is_simple(&self) -> bool;

    /// Retrieves the column's `FeatureDataType`
    ///
    /// # Errors
    ///
    /// This method fails if there is no `column_name` with that name
    ///
    fn column_type(&self, column_name: &str) -> Result<FeatureDataType>;

    /// Get a copy of the column type information
    fn column_types(&self) -> HashMap<String, FeatureDataType>;

    /// Return the column names of all attributes
    fn column_names(&self) -> hash_map::Keys<'_, String, FeatureDataType>;

    /// Return the names of the columns of this type
    fn column_names_of_type(&self, column_type: FeatureDataType) -> FilteredColumnNameIter<'_>;

    /// Retrieve column data
    ///
    /// # Errors
    ///
    /// This method fails if there is no `column_name` with that name
    ///
    fn data(&self, column_name: &str) -> Result<FeatureDataRef<'_>>;

    /// Retrieve time intervals
    fn time_intervals(&self) -> &[TimeInterval];

    /// Calculate the collection bounds over all time intervals,
    /// i.e., an interval of the smallest and largest time start and end.
    fn time_bounds(&self) -> Option<TimeInterval> {
        self.time_intervals()
            .iter()
            .copied()
            .reduce(|t1, t2| t1.extend(&t2))
    }

    /// Returns the byte-size of this collection
    fn byte_size(&self) -> usize;
}

pub struct ColumnNamesIter<'i, I>
where
    I: Iterator<Item = &'i str> + 'i,
{
    iter: I,
}

impl<'i, I> Iterator for ColumnNamesIter<'i, I>
where
    I: Iterator<Item = &'i str> + 'i,
{
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.iter.next()
    }
}

#[derive(Debug)]
pub struct FeatureCollectionRow<'a, GeometryRef> {
    pub geometry: GeometryRef,
    pub time_interval: TimeInterval,
    data: Rc<HashMap<String, FeatureDataRef<'a>>>,
    row_num: usize,
}

impl<GeometryRef> FeatureCollectionRow<'_, GeometryRef> {
    pub fn get(&self, column_name: &str) -> Option<FeatureDataValue> {
        self.data
            .get(column_name)
            .map(|col| col.get_unchecked(self.row_num))
    }

    pub fn index(&self) -> usize {
        self.row_num
    }
}

pub struct FeatureCollectionIterator<'a, GeometryIter> {
    geometries: GeometryIter,
    time_intervals: slice::Iter<'a, TimeInterval>,
    data: Rc<HashMap<String, FeatureDataRef<'a>>>,
    row_num: usize,
}

impl<'a, GeometryIter, GeometryRef> FeatureCollectionIterator<'a, GeometryIter>
where
    GeometryIter: std::iter::Iterator<Item = GeometryRef>,
    GeometryRef: crate::primitives::GeometryRef,
{
    #[allow(clippy::missing_panics_doc)]
    pub fn new<CollectionType: Geometry + ArrowTyped>(
        collection: &'a FeatureCollection<CollectionType>,
        geometries: GeometryIter,
    ) -> Self {
        FeatureCollectionIterator {
            geometries,
            time_intervals: collection.time_intervals().iter(),
            data: Rc::new(
                collection
                    .column_names()
                    .filter(|x| !FeatureCollection::<CollectionType>::is_reserved_name(x))
                    .map(|x| {
                        (
                            x.clone(),
                            collection.data(x).expect("reserved columns were filtered"),
                        )
                    })
                    .collect(),
            ),
            row_num: 0,
        }
    }
}

impl<'a, GeometryIter, GeometryRef> Iterator for FeatureCollectionIterator<'a, GeometryIter>
where
    GeometryIter: std::iter::Iterator<Item = GeometryRef>,
    GeometryRef: crate::primitives::GeometryRef,
{
    type Item = FeatureCollectionRow<'a, GeometryRef>;

    fn next(&mut self) -> Option<Self::Item> {
        let row_num = self.row_num;
        self.row_num += 1;

        let time_interval = self.time_intervals.next()?;
        let geometry = self.geometries.next()?;

        Some(FeatureCollectionRow {
            geometry,
            time_interval: *time_interval,
            data: Rc::clone(&self.data),
            row_num,
        })
    }
}

/// Transform an object to the `GeoJson` format
pub trait ToGeoJson<'i> {
    /// Serialize the feature collection to a geo json string
    fn to_geo_json(&'i self) -> String;
}

impl<'i, CollectionType> ToGeoJson<'i> for FeatureCollection<CollectionType>
where
    CollectionType: Geometry + ArrowTyped,
    Self: IntoGeometryOptionsIterator<'i>,
{
    fn to_geo_json(&'i self) -> String {
        let mut property_maps = (0..self.len())
            .map(|_| serde_json::Map::with_capacity(self.types.len()))
            .collect::<Vec<_>>();

        for column_name in self.types.keys() {
            for (json_value, map) in self
                .data(column_name)
                .expect("must exist since it's in `types`")
                .json_values()
                .zip(property_maps.as_mut_slice())
            {
                map.insert(column_name.clone(), json_value);
            }
        }

        let features = self
            .geometry_options()
            .zip(self.time_intervals())
            .zip(property_maps)
            .map(
                |((geometry_option, time_interval), properties)| geojson::Feature {
                    bbox: None,
                    geometry: geometry_option.map(Into::into),
                    id: None,
                    properties: Some(properties),
                    foreign_members: Some(Map::from_iter([(
                        "when".to_string(),
                        time_interval.as_geo_json_event(),
                    )])),
                },
            )
            .collect();

        let feature_collection = geojson::FeatureCollection {
            bbox: None,
            features,
            foreign_members: None,
        };

        feature_collection.to_string()
    }
}

impl<CollectionType> FeatureCollectionInfos for FeatureCollection<CollectionType>
where
    CollectionType: Geometry + ArrowTyped,
{
    fn len(&self) -> usize {
        self.table.len()
    }

    fn is_simple(&self) -> bool {
        if !CollectionType::IS_GEOMETRY {
            return true; // a `FeatureCollection` without geometry column is simple by default
        }

        let array_ref = self
            .table
            .column_by_name(Self::GEOMETRY_COLUMN_NAME)
            .expect("must be there for collections with geometry");

        let features_array: &ListArray = downcast_array(array_ref);

        // TODO: assumes multi features, could be moved to `Geometry`
        let multi_geometry_array_ref = features_array.values();
        let multi_geometry_array: &ListArray = downcast_array(multi_geometry_array_ref);

        multi_geometry_array.len() == features_array.len()
    }

    fn column_type(&self, column_name: &str) -> Result<FeatureDataType> {
        ensure!(
            !Self::is_reserved_name(column_name),
            error::CannotAccessReservedColumn {
                name: column_name.to_string(),
            }
        );

        if let Some(feature_data_type) = self.types.get(column_name) {
            Ok(*feature_data_type)
        } else {
            Err(error::FeatureCollectionError::ColumnDoesNotExist {
                name: column_name.to_string(),
            }
            .into())
        }
    }

    fn data(&self, column_name: &str) -> Result<FeatureDataRef<'_>> {
        ensure!(
            !Self::is_reserved_name(column_name),
            error::CannotAccessReservedColumn {
                name: column_name.to_string(),
            }
        );

        let column = self.table.column_by_name(column_name).ok_or_else(|| {
            FeatureCollectionError::ColumnDoesNotExist {
                name: column_name.to_string(),
            }
        })?;

        Ok(
            match self.types.get(column_name).expect("previously checked") {
                FeatureDataType::Float => {
                    let array: &arrow::array::Float64Array = downcast_array(column);
                    FloatDataRef::new(array.values(), array.nulls()).into()
                }
                FeatureDataType::Text => {
                    let array: &arrow::array::StringArray = downcast_array(column);
                    TextDataRef::new(array).into()
                }
                FeatureDataType::Int => {
                    let array: &arrow::array::Int64Array = downcast_array(column);
                    IntDataRef::new(array.values(), array.nulls()).into()
                }
                FeatureDataType::Category => {
                    let array: &arrow::array::UInt8Array = downcast_array(column);
                    CategoryDataRef::new(array.values(), array.nulls()).into()
                }
                FeatureDataType::Bool => {
                    let array: &arrow::array::BooleanArray = downcast_array(column);
                    // TODO: This operation is quite expensive for getting a reference
                    let transformed: Vec<_> = array.iter().map(|x| x.unwrap_or(false)).collect();
                    BoolDataRef::new(transformed, array.nulls()).into()
                }
                FeatureDataType::DateTime => {
                    let array: &arrow::array::Date64Array = downcast_array(column);
                    // SAFETY: `TimeInstance` is `repr(C)` with a single `i64`, and the slice has the length of the array.
                    // The collection owns the buffer, so it lives as long as `&self`.
                    let timestamps = unsafe {
                        slice::from_raw_parts(
                            array.values().as_ptr().cast::<TimeInstance>(),
                            array.len(),
                        )
                    };
                    DateTimeDataRef::new(timestamps, array.nulls()).into()
                }
            },
        )
    }

    fn time_intervals(&self) -> &[TimeInterval] {
        let features_ref = self
            .table
            .column_by_name(Self::TIME_COLUMN_NAME)
            .expect("The time column should have been added during creation of the collection");
        let features: &<TimeInterval as ArrowTyped>::ArrowArray = downcast_array(features_ref);

        let number_of_time_intervals = self.len();

        let timestamps_ref = features.values();
        let timestamps: &arrow::array::Int64Array = downcast_array(timestamps_ref);

        // SAFETY: `TimeInterval` is `repr(C)` with two `i64`, and the child array has two of them per feature.
        // The collection owns the buffer, so it lives as long as `&self`.
        unsafe {
            slice::from_raw_parts(
                timestamps.values().as_ptr().cast::<TimeInterval>(),
                number_of_time_intervals,
            )
        }
    }

    fn column_types(&self) -> HashMap<String, FeatureDataType> {
        self.types.clone()
    }

    fn byte_size(&self) -> usize {
        let table_size = self.table.get_array_memory_size();

        // TODO: store information? avoid re-calculation?
        let map_size = mem::size_of_val(&self.types)
            + self
                .types
                .iter()
                .map(|(k, v)| mem::size_of_val(k) + k.len() + mem::size_of_val(v))
                .sum::<usize>();

        table_size + map_size
    }

    fn column_names_of_type(&self, column_type: FeatureDataType) -> FilteredColumnNameIter<'_> {
        FilteredColumnNameIter {
            iter: self.types.iter(),
            column_type,
        }
    }

    fn column_names(&self) -> hash_map::Keys<'_, String, FeatureDataType> {
        self.types.keys()
    }
}

pub struct FilteredColumnNameIter<'i> {
    iter: hash_map::Iter<'i, String, FeatureDataType>,
    column_type: FeatureDataType,
}

impl<'i> Iterator for FilteredColumnNameIter<'i> {
    type Item = &'i str;

    fn next(&mut self) -> Option<Self::Item> {
        let column_type = &self.column_type;
        self.iter.find_map(|(k, v)| {
            if v == column_type {
                Some(k.as_str())
            } else {
                None
            }
        })
    }
}

impl<CollectionType> FeatureCollection<CollectionType>
where
    CollectionType: Geometry + ArrowTyped,
{
    /// Create an empty `FeatureCollection`.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use geoengine_datatypes::collections::{MultiPointCollection, FeatureCollection, FeatureCollectionInfos};
    ///
    /// let pc = MultiPointCollection::empty();
    ///
    /// assert_eq!(pc.len(), 0);
    /// ```
    #[allow(clippy::missing_panics_doc)]
    pub fn empty() -> Self {
        Self::from_data(vec![], vec![], Default::default(), CacheHint::no_cache())
            .expect("should not fail because no data is given")
    }

    /// Create a `FeatureCollection` from data
    ///
    /// # Examples
    ///
    /// ```rust
    /// use geoengine_datatypes::collections::{MultiPointCollection, FeatureCollection, FeatureCollectionInfos};
    /// use geoengine_datatypes::primitives::{Coordinate2D, TimeInterval, FeatureData, MultiPoint, CacheHint};
    /// use std::collections::HashMap;
    ///
    /// let pc = MultiPointCollection::from_data(
    ///     MultiPoint::many(vec![vec![(0., 0.)], vec![(1., 1.)]]).unwrap(),
    ///     vec![TimeInterval::new_unchecked(0, 1), TimeInterval::new_unchecked(0, 1)],
    ///     {
    ///         let mut map = HashMap::new();
    ///         map.insert("float".into(), FeatureData::Float(vec![0., 1.]));
    ///         map
    ///     },
    ///     CacheHint::no_cache(),
    /// ).unwrap();
    ///
    /// assert_eq!(pc.len(), 2);
    /// ```
    ///
    /// # Errors
    ///
    /// This constructor fails if the data lengths are different or `data`'s keys use a reserved name
    ///
    pub fn from_data(
        features: Vec<CollectionType>,
        time_intervals: Vec<TimeInterval>,
        data: HashMap<String, FeatureData>,
        cache_hint: CacheHint,
    ) -> Result<Self> {
        let number_of_rows = time_intervals.len();
        let number_of_column: usize = data.len() + 1 + usize::from(CollectionType::IS_GEOMETRY);

        let mut columns: Vec<Field> = Vec::with_capacity(number_of_column);
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(number_of_column);

        if CollectionType::IS_GEOMETRY {
            ensure!(
                features.len() == number_of_rows,
                error::UnmatchedLength {
                    a: features.len(),
                    b: number_of_rows
                }
            );

            columns.push(Field::new(
                Self::GEOMETRY_COLUMN_NAME,
                CollectionType::arrow_data_type(),
                false,
            ));

            let column = Self::GEOMETRY_COLUMN_NAME;
            let geometries =
                CollectionType::from_vec(features).context(error::CreateColumn { column })?;
            arrays.push(Arc::new(geometries));
        }

        columns.push(Field::new(
            Self::TIME_COLUMN_NAME,
            TimeInterval::arrow_data_type(),
            false,
        ));
        let column = Self::TIME_COLUMN_NAME;
        let time =
            TimeInterval::from_vec(time_intervals).context(error::CreateColumn { column })?;
        arrays.push(Arc::new(time));

        let mut types = HashMap::with_capacity(data.len());

        for (name, feature_data) in data {
            ensure!(
                !Self::is_reserved_name(&name),
                error::CannotAccessReservedColumn { name }
            );
            ensure!(
                feature_data.len() == number_of_rows,
                error::UnmatchedLength {
                    a: feature_data.len(),
                    b: number_of_rows
                }
            );

            let column = Field::new(
                &name,
                feature_data.arrow_data_type(),
                feature_data.nullable(),
            );

            columns.push(column);
            arrays.push(feature_data.arrow_builder().finish());

            types.insert(name, FeatureDataType::from(&feature_data));
        }

        Ok(Self::new_from_internals(
            new_table(columns, arrays)?,
            types,
            cache_hint,
        ))
    }

    /// A convenient method for creating feature collections in tests
    pub fn from_slices<F, T, DK, DV>(
        features: &[F],
        time_intervals: &[T],
        data: &[(DK, DV)],
    ) -> Result<Self>
    where
        F: Into<CollectionType> + Clone,
        T: Into<TimeInterval> + Clone,
        DK: Into<String> + Clone,
        DV: Into<FeatureData> + Clone,
    {
        Self::from_data(
            features.iter().cloned().map(Into::into).collect(),
            time_intervals.iter().cloned().map(Into::into).collect(),
            data.iter()
                .map(|(k, v)| (k.clone().into(), v.clone().into()))
                .collect(),
            CacheHint::no_cache(),
        )
    }

    /// Checks for name conflicts with reserved names
    pub(super) fn is_reserved_name(name: &str) -> bool {
        name == Self::GEOMETRY_COLUMN_NAME || name == Self::TIME_COLUMN_NAME
    }

    fn equals_ignoring_cache_hint(&self, other: &Self) -> bool {
        if self.types != other.types {
            return false;
        }

        let mandatory_keys = if CollectionType::IS_GEOMETRY {
            vec![Self::GEOMETRY_COLUMN_NAME, Self::TIME_COLUMN_NAME]
        } else {
            vec![Self::TIME_COLUMN_NAME]
        };

        for key in self.types.keys().map(String::as_str).chain(mandatory_keys) {
            let c1 = self
                .table
                .column_by_name(key)
                .expect("column should exist because `types` and `table` are in sync");
            let c2 = other
                .table
                .column_by_name(key)
                .expect("column should exist because `types` and `table` are in sync");

            if c1 != c2 {
                return false;
            }
        }

        true
    }
}

impl<CollectionType> Clone for FeatureCollection<CollectionType> {
    fn clone(&self) -> Self {
        Self {
            table: self.table.clone(),
            types: self.types.clone(),
            collection_type: Default::default(),
            cache_hint: self.cache_hint.clone_with_current_datetime(),
        }
    }
}

impl<CollectionType> PartialEq for FeatureCollection<CollectionType>
where
    CollectionType: Geometry + ArrowTyped,
{
    fn eq(&self, other: &Self) -> bool {
        self.equals_ignoring_cache_hint(other) && self.cache_hint == other.cache_hint
    }
}

impl<CollectionType> VectorDataTyped for FeatureCollection<CollectionType>
where
    CollectionType: Geometry,
{
    fn vector_data_type(&self) -> VectorDataType {
        CollectionType::DATA_TYPE
    }
}

/// This implements `IntoGeometryOptionsIterator` for `FeatureCollection`s that implement `IntoGeometryIterator`
impl<'i, CollectionType> IntoGeometryOptionsIterator<'i> for FeatureCollection<CollectionType>
where
    CollectionType: Geometry,
    Self: IntoGeometryIterator<'i>,
    <Self as IntoGeometryIterator<'i>>::GeometryIterator:
        ExactSizeIterator + DoubleEndedIterator + Producer,
{
    type GeometryOptionIterator =
        SomeIter<<Self as IntoGeometryIterator<'i>>::GeometryIterator, Self::GeometryType>;
    type GeometryType = <Self as crate::collections::IntoGeometryIterator<'i>>::GeometryType;

    fn geometry_options(&'i self) -> Self::GeometryOptionIterator {
        SomeIter::new(self.geometries())
    }
}

/// Types that are suitable to act as filters
pub trait FilterArray: Into<BooleanArray> {
    fn len(&self) -> usize;
}

impl FilterArray for Vec<bool> {
    fn len(&self) -> usize {
        Vec::<_>::len(self)
    }
}

impl FilterArray for BooleanArray {
    fn len(&self) -> usize {
        <Self as arrow::array::Array>::len(self)
    }
}

fn update_filter_array(
    filter_array: &mut Option<BooleanArray>,
    partial_filter_a: Option<BooleanArray>,
    partial_filter_b: Option<BooleanArray>,
) -> Result<(), ArrowError> {
    let partial_filter = match (partial_filter_a, partial_filter_b) {
        (Some(f1), Some(f2)) => Some(arrow::compute::and(&f1, &f2)?),
        (Some(f1), None) => Some(f1),
        (None, Some(f2)) => Some(f2),
        (None, None) => None,
    };

    *filter_array = match (filter_array.take(), partial_filter) {
        (Some(f1), Some(f2)) => Some(arrow::compute::or(&f1, &f2)?),
        (Some(f1), None) => Some(f1),
        (None, Some(f2)) => Some(f2),
        (None, None) => None,
    };

    Ok(())
}

/// Extends `filter` so that it also keeps the null values of `column`.
fn or_null(
    filter: &BooleanArray,
    column: &dyn arrow::array::Array,
) -> Result<BooleanArray, ArrowError> {
    let null_flags = arrow::compute::is_null(column)?;
    arrow::compute::or_kleene(filter, &null_flags)
}

fn apply_filter_on_bound<'b, T, A>(
    bound: Bound<&'b FeatureDataValue>,
    array: &'b A,
    included_fn: fn(
        &dyn arrow_array::Datum,
        &dyn arrow_array::Datum,
    ) -> Result<BooleanArray, ArrowError>,
    excluded_fn: fn(
        &dyn arrow_array::Datum,
        &dyn arrow_array::Datum,
    ) -> Result<BooleanArray, ArrowError>,
    column: &str,
) -> Result<Option<BooleanArray>>
where
    T: TryFrom<&'b FeatureDataValue, Error = error::FeatureCollectionError> + arrow_array::Datum,
    A: arrow_array::Array,
{
    let (compare, value) = match bound {
        Bound::Included(value) => (included_fn, value),
        Bound::Excluded(value) => (excluded_fn, value),
        Bound::Unbounded => return Ok(None),
    };
    let filter =
        compare(array, &T::try_from(value)?).context(error::EvaluateRangeFilter { column })?;
    Ok(Some(filter))
}

fn apply_filters<'b, T, A, R>(
    array: &'b A,
    filter_array: &mut Option<BooleanArray>,
    ranges: &'b [R],
    column: &str,
) -> Result<()>
where
    T: TryFrom<&'b FeatureDataValue, Error = error::FeatureCollectionError> + arrow_array::Datum,
    R: RangeBounds<FeatureDataValue>,
    A: arrow_array::Array,
{
    for range in ranges {
        update_filter_array(
            filter_array,
            apply_filter_on_bound::<T, _>(
                range.start_bound(),
                array,
                arrow_ord::cmp::gt_eq,
                arrow_ord::cmp::gt,
                column,
            )?,
            apply_filter_on_bound::<T, _>(
                range.end_bound(),
                array,
                arrow_ord::cmp::lt_eq,
                arrow_ord::cmp::lt,
                column,
            )?,
        )
        .context(error::EvaluateRangeFilter { column })?;
    }

    Ok(())
}

/// A way to compare two `FeatureCollection`s ignoring the `CacheHint` and only considering the actual data.
pub trait ChunksEqualIgnoringCacheHint<C> {
    fn chunks_equal_ignoring_cache_hint(&self, other: &dyn IterableFeatureCollection<C>) -> bool;
}

/// Allow comparing Iterables of `BaseTile` ignoring the `CacheHint` and only considering the actual data.
pub trait IterableFeatureCollection<C> {
    fn iter_chunks(&self) -> Box<dyn Iterator<Item = &FeatureCollection<C>> + '_>;
}

struct SingleChunkIter<'a, C> {
    chunk: Option<&'a FeatureCollection<C>>,
}

impl<'a, C> Iterator for SingleChunkIter<'a, C> {
    type Item = &'a FeatureCollection<C>;

    fn next(&mut self) -> Option<Self::Item> {
        self.chunk.take()
    }
}

impl<C> IterableFeatureCollection<C> for FeatureCollection<C> {
    fn iter_chunks(&self) -> Box<dyn Iterator<Item = &FeatureCollection<C>> + '_> {
        Box::new(SingleChunkIter { chunk: Some(self) })
    }
}

impl<C> IterableFeatureCollection<C> for Vec<FeatureCollection<C>> {
    fn iter_chunks(&self) -> Box<dyn Iterator<Item = &FeatureCollection<C>> + '_> {
        Box::new(self.iter())
    }
}

impl<C, const N: usize> IterableFeatureCollection<C> for [FeatureCollection<C>; N] {
    fn iter_chunks(&self) -> Box<dyn Iterator<Item = &FeatureCollection<C>> + '_> {
        Box::new(self.iter())
    }
}

impl<C, I: IterableFeatureCollection<C>> ChunksEqualIgnoringCacheHint<C> for I
where
    C: Geometry + ArrowTyped,
{
    fn chunks_equal_ignoring_cache_hint(&self, other: &dyn IterableFeatureCollection<C>) -> bool {
        let mut iter_self = self.iter_chunks();
        let mut iter_other = other.iter_chunks();

        loop {
            match (iter_self.next(), iter_other.next()) {
                (Some(a), Some(b)) => {
                    if !a.equals_ignoring_cache_hint(b) {
                        return false;
                    }
                }
                // both iterators are exhausted
                (None, None) => return true,
                // one iterator is exhausted, the other is not, so they are not equal
                _ => return false,
            }
        }
    }
}

/// (De)serializes a `FeatureCollection` with its table as JSON rows, e.g.
/// `{"__geometry": [[0.0, 0.1]], "__time": [0, 1], "foo": 1}`.
///
/// The Arrow schema is not serialized, since it follows from the `types` and the geometry type.
/// Non-finite floats are written as the strings `"NaN"`, `"inf"` and `"-inf"`, since JSON has no numbers for them.
/// This also applies to the coordinates of the geometries.
/// Dates are written as milliseconds since the Unix epoch, since the JSON reader cannot parse every date string,
/// e.g., years with more than four digits.
///
/// Floats survive the round trip bit for bit, since `serde_json` writes them in their shortest form
/// and parses them correctly rounded (feature `float_roundtrip`).
mod table_serde {
    use super::*;
    use arrow::datatypes::{FieldRef, Schema};
    use arrow::json::writer::{
        Encoder, EncoderFactory, EncoderOptions, JsonArray, NullableEncoder,
    };
    use arrow::json::{ReaderBuilder, WriterBuilder};
    use arrow::record_batch::RecordBatch;
    use arrow_array::cast::AsArray;
    use serde::Serializer;
    use serde::ser::Error as _;
    use serde_json::Value;

    type Row = Map<String, Value>;

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct SerializedFeatureCollection {
        table: Vec<Row>,
        types: HashMap<String, FeatureDataType>,
        cache_hint: CacheHint,
    }

    pub fn serialize<S>(table: &StructArray, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut writer = WriterBuilder::new()
            .with_explicit_nulls(true)
            .with_encoder_factory(Arc::new(TableEncoderFactory))
            .build::<_, JsonArray>(Vec::new());
        writer
            .write(&RecordBatch::from(table))
            .map_err(S::Error::custom)?;
        writer.finish().map_err(S::Error::custom)?;

        let mut rows: Vec<Row> =
            serde_json::from_slice(&writer.into_inner()).map_err(S::Error::custom)?;

        // the column order of the table depends on a `HashMap`
        for row in &mut rows {
            row.sort_keys();
        }

        serializer.collect_seq(rows)
    }

    /// Replaces the encoders of the JSON writer whose output the JSON reader cannot read back unchanged.
    ///
    /// The writer also asks it for the values of lists, e.g., the coordinates of the geometries.
    #[derive(Debug)]
    struct TableEncoderFactory;

    impl EncoderFactory for TableEncoderFactory {
        fn make_default_encoder<'a>(
            &self,
            _field: &'a FieldRef,
            array: &'a dyn Array,
            _options: &'a EncoderOptions,
        ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
            let encoder: Box<dyn Encoder + 'a> = match array.data_type() {
                DataType::Float64 => Box::new(FloatEncoder(array.as_primitive::<Float64Type>())),
                DataType::Date64 => Box::new(DateEncoder(array.as_primitive::<Date64Type>())),
                _ => return Ok(None),
            };

            Ok(Some(NullableEncoder::new(encoder, array.nulls().cloned())))
        }
    }

    /// Writes non-finite floats as strings, since the JSON writer would write them as `null`.
    struct FloatEncoder<'a>(&'a Float64Array);

    impl Encoder for FloatEncoder<'_> {
        fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
            let value = self.0.value(idx);

            let result = if value.is_finite() {
                serde_json::to_writer(out, &value)
            } else {
                serde_json::to_writer(out, &value.to_string())
            };

            result.expect("writing a float or a string to a `Vec` should not fail");
        }
    }

    /// Writes dates as milliseconds, since the JSON writer would write them as strings, which fails for dates outside
    /// of `chrono`'s range and yields strings that the JSON reader cannot parse for years with more than four digits.
    struct DateEncoder<'a>(&'a Date64Array);

    impl Encoder for DateEncoder<'_> {
        fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
            serde_json::to_writer(out, &self.0.value(idx))
                .expect("writing an integer to a `Vec` should not fail");
        }
    }

    impl<CollectionType> TryFrom<SerializedFeatureCollection> for FeatureCollection<CollectionType>
    where
        CollectionType: Geometry + ArrowTyped,
    {
        type Error = crate::error::Error;

        fn try_from(serialized: SerializedFeatureCollection) -> Result<Self, Self::Error> {
            let SerializedFeatureCollection {
                table,
                types,
                cache_hint,
            } = serialized;

            let mut fields = Vec::with_capacity(types.len() + 2);
            if CollectionType::IS_GEOMETRY {
                fields.push(Field::new(
                    Self::GEOMETRY_COLUMN_NAME,
                    CollectionType::arrow_data_type(),
                    false,
                ));
            }
            fields.push(Field::new(
                Self::TIME_COLUMN_NAME,
                TimeInterval::arrow_data_type(),
                false,
            ));
            for (name, data_type) in &types {
                ensure!(
                    !Self::is_reserved_name(name),
                    error::CannotAccessReservedColumn { name: name.clone() }
                );
                fields.push(Field::new(
                    name,
                    data_type.arrow_data_type(),
                    data_type.nullable(),
                ));
            }
            let schema = Arc::new(Schema::new(fields));

            let mut json_lines = Vec::new();
            for row in &table {
                serde_json::to_writer(&mut json_lines, row)
                    .expect("writing a JSON object with string keys to a `Vec` should not fail");
                json_lines.push(b'\n');
            }

            let read_batch = || {
                let mut reader = ReaderBuilder::new(schema.clone())
                    .with_batch_size(table.len().max(1))
                    .with_strict_mode(true)
                    .build(json_lines.as_slice())?;

                match reader.next() {
                    Some(batch) => batch,
                    None => Ok(RecordBatch::new_empty(schema)),
                }
            };
            let batch = read_batch().context(error::DeserializeTable)?;

            Ok(Self::new_from_internals(batch.into(), types, cache_hint))
        }
    }
}

impl<P, G> Reproject<P> for FeatureCollection<G>
where
    P: CoordinateProjection,
    G: Geometry + ArrowTyped,
    Self: ReplaceRawArrayCoords + GeometryCollection,
{
    type Out = Self;

    fn reproject(&self, projector: &P) -> Result<Self::Out> {
        // get the coordinates
        let coords_ref = self.coordinates();
        // reproject them...
        let projected_coords = projector.project_coordinates(coords_ref)?;

        // transform the coordinates into a byte slice and create a Buffer from it.
        // SAFETY: `Coordinate2D` is `repr(C)` with two `f64`, so it has no padding, and any byte is a valid `u8`.
        // The bytes are copied while the vector is alive.
        let coords_buffer = unsafe {
            let coord_bytes: &[u8] = slice::from_raw_parts(
                projected_coords.as_ptr().cast::<u8>(),
                projected_coords.len() * std::mem::size_of::<Coordinate2D>(),
            );
            Buffer::from(coord_bytes)
        };

        // get the offsets (reuse)
        let geometries_ref = self
            .table
            .column_by_name(Self::GEOMETRY_COLUMN_NAME)
            .expect("There should exist a geometry column because it was added to the collection during construction.");

        let feature_array = Self::replace_raw_coords(geometries_ref, coords_buffer)?;

        let mut columns = Vec::<arrow::datatypes::Field>::with_capacity(self.table.num_columns());
        let mut column_values =
            Vec::<arrow::array::ArrayRef>::with_capacity(self.table.num_columns());

        // copy geometry data if feature collection is geo collection
        // if CollectionType::IS_GEOMETRY {
        columns.push(arrow::datatypes::Field::new(
            Self::GEOMETRY_COLUMN_NAME,
            G::arrow_data_type(),
            false,
        ));
        column_values.push(Arc::new(ListArray::from(feature_array)));
        // }

        // copy time data
        columns.push(arrow::datatypes::Field::new(
            Self::TIME_COLUMN_NAME,
            TimeInterval::arrow_data_type(),
            false,
        ));
        column_values.push(
            self.table
                .column_by_name(Self::TIME_COLUMN_NAME)
                .expect("The time column should exist because it was added to the collection during construction.")
                .clone(),
        );

        // copy remaining attribute data
        for (column_name, column_type) in &self.types {
            columns.push(arrow::datatypes::Field::new(
                column_name,
                column_type.arrow_data_type(),
                column_type.nullable(),
            ));
            column_values.push(
                self.table
                    .column_by_name(column_name)
                    .expect("The attribute column should exist becasue `types` and `table` are in sync.")
                    .clone(),
            );
        }

        Ok(Self::new_from_internals(
            new_table(columns, column_values)?,
            self.types.clone(),
            self.cache_hint,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::collections::DataCollection;
    use crate::primitives::{MultiLineString, MultiPoint, MultiPolygon, NoGeometry};

    #[test]
    fn it_names_the_columns_of_a_table_that_cannot_be_assembled() {
        let fields = vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ];
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![1, 2])),
        ];

        let error = crate::error::Error::from(new_table(fields, arrays).unwrap_err());

        assert_eq!(
            geoengine_error::ErrorReport::new(&error).to_string(),
            indoc::indoc! {r#"
                Feature collection error
                  1: Cannot assemble a feature collection from the columns ["a", "b"]
                  2: Invalid argument error: Incorrect array length for StructArray field "b", expected 1 got 2"#}
        );
    }

    #[test]
    fn is_reserved_name() {
        assert!(FeatureCollection::<MultiPoint>::is_reserved_name(
            "__geometry"
        ));
        assert!(!FeatureCollection::<NoGeometry>::is_reserved_name("foobar"));
    }

    #[test]
    fn byte_size() {
        fn gen_collection(length: usize) -> FeatureCollection<NoGeometry> {
            FeatureCollection::<NoGeometry>::from_data(
                vec![],
                vec![TimeInterval::new(0, 1).unwrap(); length],
                Default::default(),
                CacheHint::no_cache(),
            )
            .unwrap()
        }

        fn time_interval_size(length: usize) -> usize {
            let base = 104;

            assert_eq!(mem::size_of::<arrow::array::FixedSizeListArray>(), base);

            if length == 0 {
                return base;
            }
            let buffer = (((length - 1) / 4) + 1) * ((8 + 8) * 4);
            // not quite clear where this comes from
            let dynamic_size_deduction = 48 - ((length - 1) % 4) * 16;

            base + buffer - dynamic_size_deduction
        }

        let empty_hash_map_size = 48;
        assert_eq!(
            mem::size_of::<HashMap<String, FeatureData>>(),
            empty_hash_map_size
        );

        let struct_stack_size = 104;
        assert_eq!(mem::size_of::<StructArray>(), struct_stack_size);

        let arrow_overhead_bytes = 96;

        for i in 0..10 {
            let computed_size = gen_collection(i).byte_size();
            let expected_size = empty_hash_map_size
                + struct_stack_size
                + arrow_overhead_bytes
                + time_interval_size(i);
            assert_eq!(computed_size, expected_size, "failed for i={i}");
        }
    }

    #[test]
    fn rename_columns_fails() {
        let collection = DataCollection::from_data(
            vec![],
            vec![TimeInterval::new(0, 1).unwrap(); 1],
            [
                ("foo".to_string(), FeatureData::Int(vec![1])),
                ("bar".to_string(), FeatureData::Int(vec![2])),
            ]
            .iter()
            .cloned()
            .collect(),
            CacheHint::no_cache(),
        )
        .unwrap();

        assert!(
            collection
                .rename_columns(&[("foo", "baz"), ("bar", "baz")])
                .is_err()
        );
    }

    fn collection_with_all_types() -> FeatureCollection<MultiPoint> {
        FeatureCollection::<MultiPoint>::from_data(
            MultiPoint::many(vec![vec![(0.0, 0.1)], vec![(1.0, 1.1), (2.0, 2.1)]]).unwrap(),
            vec![TimeInterval::new(0, 1).unwrap(); 2],
            [
                (
                    "text".to_string(),
                    FeatureData::NullableText(vec![Some("ä \"quoted\"".to_string()), None]),
                ),
                (
                    "float".to_string(),
                    FeatureData::NullableFloat(vec![Some(0.1), None]),
                ),
                (
                    "nonFinite".to_string(),
                    FeatureData::Float(vec![f64::NAN, f64::NEG_INFINITY]),
                ),
                ("int".to_string(), FeatureData::Int(vec![i64::MAX, -1])),
                (
                    "category".to_string(),
                    FeatureData::NullableCategory(vec![None, Some(255)]),
                ),
                ("bool".to_string(), FeatureData::Bool(vec![true, false])),
                (
                    "date".to_string(),
                    FeatureData::NullableDateTime(vec![
                        Some(TimeInstance::from_millis_unchecked(1_700_000_000_123)),
                        None,
                    ]),
                ),
            ]
            .into_iter()
            .collect(),
            CacheHint::no_cache(),
        )
        .unwrap()
    }

    #[test]
    fn it_serializes_the_table_as_json_rows() {
        let collection = collection_with_all_types();

        let serialized = serde_json::to_value(&collection).unwrap();

        assert_eq!(
            serialized,
            serde_json::json!({
                "table": [
                    {
                        "__geometry": [[0.0, 0.1]],
                        "__time": [0, 1],
                        "bool": true,
                        "category": null,
                        "date": 1_700_000_000_123_i64,
                        "float": 0.1,
                        "int": i64::MAX,
                        "nonFinite": "NaN",
                        "text": "ä \"quoted\"",
                    },
                    {
                        "__geometry": [[1.0, 1.1], [2.0, 2.1]],
                        "__time": [0, 1],
                        "bool": false,
                        "category": 255,
                        "date": null,
                        "float": null,
                        "int": -1,
                        "nonFinite": "-inf",
                        "text": null,
                    },
                ],
                "types": {
                    "bool": "bool",
                    "category": "category",
                    "date": "dateTime",
                    "float": "float",
                    "int": "int",
                    "nonFinite": "float",
                    "text": "text",
                },
                "cacheHint": collection.cache_hint,
            })
        );

        let deserialized: FeatureCollection<MultiPoint> =
            serde_json::from_value(serialized).unwrap();

        assert!(deserialized.equals_ignoring_cache_hint(&collection));
    }

    #[test]
    fn it_serializes_rows_in_a_stable_column_order() {
        let collection = collection_with_all_types();

        let serialized = serde_json::to_string(&collection).unwrap();

        assert!(serialized.starts_with(
            r#"{"table":[{"__geometry":[[0.0,0.1]],"__time":[0,1],"bool":true,"category":null,"date":"#
        ));
    }

    fn json_round_trip<G>(collection: &FeatureCollection<G>) -> FeatureCollection<G>
    where
        G: Geometry + ArrowTyped,
    {
        let serialized = serde_json::to_string(collection).unwrap();
        let deserialized: FeatureCollection<G> = serde_json::from_str(&serialized).unwrap();

        assert!(deserialized.equals_ignoring_cache_hint(collection));

        deserialized
    }

    fn assert_bitwise_eq(actual: impl IntoIterator<Item = f64>, expected: &[f64]) {
        let actual: Vec<u64> = actual.into_iter().map(f64::to_bits).collect();
        let expected: Vec<u64> = expected.iter().copied().map(f64::to_bits).collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn it_round_trips_floats_bit_exactly() {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut floats: Vec<f64> = std::iter::from_fn(|| {
            // xorshift
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            Some(f64::from_bits(state))
        })
        .filter(|value| value.is_finite())
        .take(10_000)
        .collect();
        floats.extend([
            0.1 + 0.2,
            -0.0,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            f64::MIN_POSITIVE / 3.0, // subnormal
            f64::from_bits(1),
            f64::EPSILON,
            f64::from_bits(0x000f_ffff_ffff_ffff), // largest subnormal
        ]);

        let collection = FeatureCollection::<MultiPoint>::from_data(
            floats
                .iter()
                .map(|&value| MultiPoint::new(vec![(value, -value).into()]).unwrap())
                .collect(),
            vec![TimeInterval::new(0, 1).unwrap(); floats.len()],
            [("float".to_string(), FeatureData::Float(floats.clone()))]
                .into_iter()
                .collect(),
            CacheHint::no_cache(),
        )
        .unwrap();

        let deserialized = json_round_trip(&collection);

        let FeatureDataRef::Float(column) = deserialized.data("float").unwrap() else {
            panic!("the column should be a float column");
        };
        assert_bitwise_eq(column.as_ref().iter().copied(), &floats);
        assert_bitwise_eq(
            deserialized
                .coordinates()
                .iter()
                .map(|coordinate| coordinate.x),
            &floats,
        );
        assert_bitwise_eq(
            deserialized
                .coordinates()
                .iter()
                .map(|coordinate| -coordinate.y),
            &floats,
        );
    }

    #[test]
    fn it_round_trips_dates_of_the_whole_time_range() {
        let dates = vec![
            TimeInstance::MIN,
            TimeInstance::from_millis_unchecked(-1),
            TimeInstance::from_millis_unchecked(0),
            TimeInstance::MAX,
        ];

        let collection = FeatureCollection::<NoGeometry>::from_data(
            vec![],
            vec![TimeInterval::default(); dates.len()],
            [("date".to_string(), FeatureData::DateTime(dates.clone()))]
                .into_iter()
                .collect(),
            CacheHint::no_cache(),
        )
        .unwrap();

        let serialized = serde_json::to_value(&collection).unwrap();
        assert_eq!(
            serialized["table"][0],
            serde_json::json!({
                "__time": [TimeInstance::MIN.inner(), TimeInstance::MAX.inner()],
                "date": TimeInstance::MIN.inner(),
            })
        );

        let deserialized = json_round_trip(&collection);

        let FeatureDataRef::DateTime(column) = deserialized.data("date").unwrap() else {
            panic!("the column should be a date column");
        };
        assert_eq!(column.as_ref(), dates.as_slice());
    }

    #[test]
    fn it_round_trips_non_finite_coordinates() {
        fn assert_non_finite_coordinates(coordinates: &[Coordinate2D]) {
            assert!(coordinates[1].x.is_nan());
            assert_eq!(coordinates[1].y, f64::INFINITY);
            assert_eq!(coordinates[2].x, f64::NEG_INFINITY);
        }

        let non_finite_coordinates: Vec<Coordinate2D> = vec![
            (0.0, 0.0).into(),
            (f64::NAN, f64::INFINITY).into(),
            (f64::NEG_INFINITY, 1.0).into(),
            (0.0, 0.0).into(),
        ];

        let points = FeatureCollection::<MultiPoint>::from_data(
            vec![MultiPoint::new(non_finite_coordinates.clone()).unwrap()],
            vec![TimeInterval::new(0, 1).unwrap()],
            HashMap::new(),
            CacheHint::no_cache(),
        )
        .unwrap();
        let serialized = serde_json::to_value(&points).unwrap();
        assert_eq!(
            serialized["table"][0]["__geometry"],
            serde_json::json!([[0.0, 0.0], ["NaN", "inf"], ["-inf", 1.0], [0.0, 0.0]])
        );
        assert_non_finite_coordinates(json_round_trip(&points).coordinates());

        let lines = FeatureCollection::<MultiLineString>::from_data(
            vec![MultiLineString::new(vec![non_finite_coordinates.clone()]).unwrap()],
            vec![TimeInterval::new(0, 1).unwrap()],
            HashMap::new(),
            CacheHint::no_cache(),
        )
        .unwrap();
        assert_non_finite_coordinates(json_round_trip(&lines).coordinates());

        let polygons = FeatureCollection::<MultiPolygon>::from_data(
            vec![MultiPolygon::new(vec![vec![non_finite_coordinates]]).unwrap()],
            vec![TimeInterval::new(0, 1).unwrap()],
            HashMap::new(),
            CacheHint::no_cache(),
        )
        .unwrap();
        assert_non_finite_coordinates(json_round_trip(&polygons).coordinates());
    }

    #[test]
    fn it_round_trips_polygons_and_collections_without_geometry() {
        let polygons = FeatureCollection::<MultiPolygon>::from_data(
            vec![
                MultiPolygon::new(vec![vec![vec![
                    (0.0, 0.0).into(),
                    (1.0, 0.0).into(),
                    (1.0, 1.0).into(),
                    (0.0, 0.0).into(),
                ]]])
                .unwrap(),
            ],
            vec![TimeInterval::new(0, 1).unwrap()],
            [("foo".to_string(), FeatureData::Int(vec![1]))]
                .into_iter()
                .collect(),
            CacheHint::no_cache(),
        )
        .unwrap();
        let serialized = serde_json::to_string(&polygons).unwrap();
        assert!(
            serde_json::from_str::<FeatureCollection<MultiPolygon>>(&serialized)
                .unwrap()
                .equals_ignoring_cache_hint(&polygons)
        );

        let data = FeatureCollection::<NoGeometry>::from_data(
            vec![],
            vec![TimeInterval::new(0, 1).unwrap()],
            [("foo".to_string(), FeatureData::Int(vec![1]))]
                .into_iter()
                .collect(),
            CacheHint::no_cache(),
        )
        .unwrap();
        let serialized = serde_json::to_string(&data).unwrap();
        assert!(
            serde_json::from_str::<FeatureCollection<NoGeometry>>(&serialized)
                .unwrap()
                .equals_ignoring_cache_hint(&data)
        );
    }

    #[test]
    fn it_round_trips_an_empty_collection() {
        let collection = FeatureCollection::<MultiPoint>::from_data(
            vec![],
            vec![],
            [("foo".to_string(), FeatureData::Int(vec![]))]
                .into_iter()
                .collect(),
            CacheHint::no_cache(),
        )
        .unwrap();

        let serialized = serde_json::to_value(&collection).unwrap();
        assert_eq!(serialized["table"], serde_json::json!([]));

        let deserialized: FeatureCollection<MultiPoint> =
            serde_json::from_value(serialized).unwrap();
        assert!(deserialized.equals_ignoring_cache_hint(&collection));
    }

    #[test]
    fn it_rejects_rows_that_do_not_match_the_types() {
        let deserialize = |value: serde_json::Value| {
            serde_json::from_value::<FeatureCollection<MultiPoint>>(value)
        };
        let cache_hint = CacheHint::no_cache();

        // a column without a type
        assert!(
            deserialize(serde_json::json!({
                "table": [{"__geometry": [[0.0, 0.1]], "__time": [0, 1], "foo": 1}],
                "types": {},
                "cacheHint": cache_hint,
            }))
            .is_err()
        );

        // a reserved column name
        assert!(
            deserialize(serde_json::json!({
                "table": [{"__geometry": [[0.0, 0.1]], "__time": [0, 1]}],
                "types": {"__time": "int"},
                "cacheHint": cache_hint,
            }))
            .is_err()
        );

        // a missing geometry
        assert!(
            deserialize(serde_json::json!({
                "table": [{"__time": [0, 1]}],
                "types": {},
                "cacheHint": cache_hint,
            }))
            .is_err()
        );
    }
}
