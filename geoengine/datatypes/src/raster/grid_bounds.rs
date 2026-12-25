use super::{
    BoundedGrid, GridBounds, GridContains, GridIdx, GridIntersection, GridShape, GridShapeAccess,
    GridSize, GridSpaceToLinearSpace,
};
use crate::{error, raster::GridIdx2D, util::Result};
use serde::{Deserialize, Serialize};
use snafu::ensure;
use std::hash::Hash;
use std::ops::Add;

#[derive(Debug, Ord, PartialOrd, Eq, PartialEq, Clone, Copy, Serialize, Deserialize)]
/// A bounding box for a grid where the min and max values are inclusive
pub struct GridBoundingBox<A>
where
    A: AsRef<[isize]>,
{
    min: A,
    max: A,
}

pub type GridBoundingBox1D = GridBoundingBox<[isize; 1]>;
pub type GridBoundingBox2D = GridBoundingBox<[isize; 2]>;
pub type GridBoundingBox3D = GridBoundingBox<[isize; 3]>;

impl<A> GridBoundingBox<A>
where
    A: AsRef<[isize]>,
{
    pub fn new<I: Into<GridIdx<A>>>(min: I, max: I) -> Result<Self> {
        let idx_min: GridIdx<A> = min.into();
        let idx_max: GridIdx<A> = max.into();
        for (&a, &b) in idx_min.as_slice().iter().zip(idx_max.as_slice()) {
            ensure!(
                a <= b,
                error::InvalidGridBounds {
                    min: Vec::from(idx_min.as_slice()),
                    max: Vec::from(idx_max.as_slice())
                }
            );
        }
        Ok(GridBoundingBox::new_unchecked(idx_min, idx_max))
    }

    pub fn new_unchecked<I: Into<GridIdx<A>>>(min: I, max: I) -> Self {
        let GridIdx(idx_min) = min.into();
        let GridIdx(idx_max) = max.into();
        GridBoundingBox {
            min: idx_min,
            max: idx_max,
        }
    }
}

impl GridBoundingBox1D {
    #[inline]
    pub fn x_min(&self) -> isize {
        let [x_min] = self.min;
        x_min
    }

    #[inline]
    pub fn x_max(&self) -> isize {
        let [x_max] = self.max;
        x_max
    }

    #[inline]
    pub fn x_bounds(&self) -> [isize; 2] {
        [self.x_min(), self.x_max()]
    }

    #[inline]
    pub fn new_min_max(x_min: isize, x_max: isize) -> Result<Self> {
        Self::new([x_min], [x_max])
    }
}

impl GridBoundingBox2D {
    #[inline]
    pub fn x_min(&self) -> isize {
        let [_y_min, x_min] = self.min;
        x_min
    }

    #[inline]
    pub fn x_max(&self) -> isize {
        let [_y_max, x_max] = self.max;
        x_max
    }

    #[inline]
    pub fn x_bounds(&self) -> [isize; 2] {
        [self.x_min(), self.x_max()]
    }

    #[inline]
    pub fn y_min(&self) -> isize {
        let [y_min, _x_min] = self.min;
        y_min
    }

    #[inline]
    pub fn y_max(&self) -> isize {
        let [y_max, _x_max] = self.max;
        y_max
    }

    #[inline]
    pub fn y_bounds(&self) -> [isize; 2] {
        [self.y_min(), self.y_max()]
    }

    pub fn new_min_max(y_min: isize, y_max: isize, x_min: isize, x_max: isize) -> Result<Self> {
        Self::new([y_min, x_min], [y_max, x_max])
    }

    /// The bounds grown by `[y, x]` pixels on each side.
    #[must_use]
    pub fn grown_by(&self, [y, x]: [usize; 2]) -> Self {
        let [y, x] = [y as isize, x as isize];
        Self::new_unchecked(
            [self.y_min() - y, self.x_min() - x],
            [self.y_max() + y, self.x_max() + x],
        )
    }
}

impl GridSize for GridBoundingBox<[isize; 1]> {
    type ShapeArray = [usize; 1];

    const NDIM: usize = 1;

    fn axis_size(&self) -> Self::ShapeArray {
        let GridIdx([a]) = GridIdx::from(self.max) - GridIdx::from(self.min) + 1;
        [a as usize]
    }

    fn number_of_elements(&self) -> usize {
        let [a] = self.axis_size();
        a
    }
}

impl<A, B> GridShapeAccess for GridBoundingBox<A>
where
    Self: GridSize<ShapeArray = B>,
    A: AsRef<[isize]>,
    B: AsRef<[usize]>,
    GridShape<B>: From<B>,
{
    type ShapeArray = B;
    fn grid_shape_array(&self) -> Self::ShapeArray {
        self.axis_size()
    }
}

impl GridSize for GridBoundingBox<[isize; 2]> {
    type ShapeArray = [usize; 2];

    const NDIM: usize = 2;

    fn axis_size(&self) -> Self::ShapeArray {
        let GridIdx([a, b]) = GridIdx::from(self.max) - GridIdx::from(self.min) + 1;
        [a as usize, b as usize]
    }

    fn number_of_elements(&self) -> usize {
        let [a, b] = self.axis_size();
        a * b
    }
}

impl GridSize for GridBoundingBox<[isize; 3]> {
    type ShapeArray = [usize; 3];

    const NDIM: usize = 3;

    fn axis_size(&self) -> Self::ShapeArray {
        let GridIdx([a, b, c]) = GridIdx::from(self.max) - GridIdx::from(self.min) + 1;
        [a as usize, b as usize, c as usize]
    }

    fn number_of_elements(&self) -> usize {
        let [a, b, c] = self.axis_size();
        a * b * c
    }
}

impl<A> GridBounds for GridBoundingBox<A>
where
    A: AsRef<[isize]> + Into<GridIdx<A>> + Clone,
{
    type IndexArray = A;

    fn min_index(&self) -> GridIdx<A> {
        self.min.clone().into()
    }

    fn max_index(&self) -> GridIdx<A> {
        self.max.clone().into()
    }
}

impl GridIntersection for GridBoundingBox1D {
    fn intersection(&self, other: &Self) -> Option<Self> {
        let [self_x_min] = self.min;
        let [other_x_min] = other.min;

        let [self_x_max] = self.max;
        let [other_x_max] = other.max;

        crate::util::ranges::overlap_inclusive((self_x_min, self_x_max), (other_x_min, other_x_max))
            .map(|(min, max)| GridBoundingBox::new_unchecked([min], [max]))
    }
}

impl GridIntersection for GridBoundingBox2D {
    fn intersection(&self, other: &Self) -> Option<Self> {
        let [self_y_min, self_x_min] = self.min;
        let [other_y_min, other_x_min] = other.min;

        let [self_y_max, self_x_max] = self.max;
        let [other_y_max, other_x_max] = other.max;

        let y_overlap = crate::util::ranges::overlap_inclusive(
            (self_y_min, self_y_max),
            (other_y_min, other_y_max),
        );
        let x_overlap = crate::util::ranges::overlap_inclusive(
            (self_x_min, self_x_max),
            (other_x_min, other_x_max),
        );

        if let (Some((y_min, y_max)), Some((x_min, x_max))) = (y_overlap, x_overlap) {
            return Some(GridBoundingBox2D::new_unchecked(
                [y_min, x_min],
                [y_max, x_max],
            ));
        }
        None
    }
}

impl GridIntersection for GridBoundingBox3D {
    fn intersection(&self, other: &Self) -> Option<Self> {
        let [self_z_min, self_y_min, self_x_min] = self.min;
        let [other_z_min, other_y_min, other_x_min] = other.min;

        let [self_z_max, self_y_max, self_x_max] = self.max;
        let [other_z_max, other_y_max, other_x_max] = other.max;

        let z_overlap = crate::util::ranges::overlap_inclusive(
            (self_z_min, self_z_max),
            (other_z_min, other_z_max),
        );
        let y_overlap = crate::util::ranges::overlap_inclusive(
            (self_y_min, self_y_max),
            (other_y_min, other_y_max),
        );
        let x_overlap = crate::util::ranges::overlap_inclusive(
            (self_x_min, self_x_max),
            (other_x_min, other_x_max),
        );

        if let (Some((z_min, z_max)), Some((y_min, y_max)), Some((x_min, x_max))) =
            (z_overlap, y_overlap, x_overlap)
        {
            return Some(GridBoundingBox3D::new_unchecked(
                [z_min, y_min, x_min],
                [z_max, y_max, x_max],
            ));
        }
        None
    }
}

impl GridSpaceToLinearSpace for GridBoundingBox<[isize; 1]> {
    type IndexArray = [isize; 1];

    fn strides(&self) -> Self::ShapeArray {
        [1]
    }

    fn linear_space_index_unchecked<I: Into<GridIdx<Self::IndexArray>>>(&self, index: I) -> usize {
        let idx = index.into();
        debug_assert!(self.contains(&idx));
        let GridIdx([zero_idx_x]) = idx - GridIdx::from(self.min);
        let [stride_x] = self.strides();
        zero_idx_x as usize * stride_x
    }

    fn linear_space_index<I: Into<GridIdx<Self::IndexArray>>>(&self, index: I) -> Result<usize> {
        let real_index = index.into();
        ensure!(
            self.contains(&real_index),
            error::GridIndexOutOfBounds {
                index: Vec::from(real_index.0),
                min_index: Vec::from(self.min_index().0),
                max_index: Vec::from(self.max_index().0)
            }
        );
        Ok(self.linear_space_index_unchecked(real_index))
    }

    fn grid_idx_unchecked(&self, linear_idx: usize) -> GridIdx<[isize; 1]> {
        let zero_idx = GridIdx([(linear_idx) as isize]);
        zero_idx + GridIdx::from(self.min)
    }
}

impl GridSpaceToLinearSpace for GridBoundingBox<[isize; 2]> {
    type IndexArray = [isize; 2];

    fn strides(&self) -> Self::ShapeArray {
        [self.axis_size_x(), 1]
    }

    fn linear_space_index_unchecked<I: Into<GridIdx<Self::IndexArray>>>(&self, index: I) -> usize {
        let idx = index.into();
        debug_assert!(self.contains(&idx));
        let GridIdx([zero_idx_y, zero_idx_x]) = idx - GridIdx::from(self.min);
        let [stride_y, stride_x] = self.strides();
        zero_idx_y as usize * stride_y + zero_idx_x as usize * stride_x
    }

    fn grid_idx_unchecked(&self, linear_idx: usize) -> GridIdx<[isize; 2]> {
        let [stride_y, _stride_x] = self.strides();
        let zero_idx = GridIdx([
            (linear_idx / stride_y) as isize,
            (linear_idx % stride_y) as isize,
        ]);
        zero_idx + GridIdx::from(self.min)
    }

    fn linear_space_index<I: Into<GridIdx<Self::IndexArray>>>(&self, index: I) -> Result<usize> {
        let real_index = index.into();
        ensure!(
            self.contains(&real_index),
            error::GridIndexOutOfBounds {
                index: Vec::from(real_index.0),
                min_index: Vec::from(self.min_index().0),
                max_index: Vec::from(self.max_index().0)
            }
        );
        Ok(self.linear_space_index_unchecked(real_index))
    }
}

impl GridSpaceToLinearSpace for GridBoundingBox<[isize; 3]> {
    type IndexArray = [isize; 3];

    fn strides(&self) -> Self::ShapeArray {
        [
            self.axis_size_y() * self.axis_size_x(),
            self.axis_size_x(),
            1,
        ]
    }

    fn linear_space_index_unchecked<I: Into<GridIdx<Self::IndexArray>>>(&self, index: I) -> usize {
        let idx = index.into();
        debug_assert!(self.contains(&idx));
        let GridIdx([zero_idx_z, zero_idx_y, zero_idx_x]) = idx - GridIdx::from(self.min);
        let [stride_z, stride_y, stride_x] = self.strides();
        zero_idx_z as usize * stride_z
            + zero_idx_y as usize * stride_y
            + zero_idx_x as usize * stride_x
    }

    fn linear_space_index<I: Into<GridIdx<Self::IndexArray>>>(&self, index: I) -> Result<usize> {
        let real_index = index.into();
        ensure!(
            self.contains(&real_index),
            error::GridIndexOutOfBounds {
                index: Vec::from(real_index.0),
                min_index: Vec::from(self.min_index().0),
                max_index: Vec::from(self.max_index().0)
            }
        );
        Ok(self.linear_space_index_unchecked(real_index))
    }

    fn grid_idx_unchecked(&self, linear_idx: usize) -> GridIdx<[isize; 3]> {
        let [stride_z, stride_y, _stride_x] = self.strides();
        let zero_idx = GridIdx([
            (linear_idx / stride_z) as isize,
            ((linear_idx % stride_z) / stride_y) as isize,
            (linear_idx % stride_y) as isize,
        ]);
        zero_idx + GridIdx::from(self.min)
    }
}

impl<G> BoundedGrid for G
where
    G: GridBounds,
{
    type IndexArray = G::IndexArray;

    fn bounding_box(&self) -> GridBoundingBox<Self::IndexArray> {
        GridBoundingBox::new_unchecked(self.min_index(), self.max_index())
    }
}

impl GridContains<GridBoundingBox2D> for GridBoundingBox2D {
    fn contains(&self, other: &GridBoundingBox2D) -> bool {
        let [self_y_min, self_x_min] = self.min;
        let [other_y_min, other_x_min] = other.min;

        let [self_y_max, self_x_max] = self.max;
        let [other_y_max, other_x_max] = other.max;

        self_y_min <= other_y_min
            && self_x_min <= other_x_min
            && self_y_max >= other_y_max
            && self_x_max >= other_x_max
    }
}

pub trait GridBoundingBoxExt: GridBounds {
    fn extend(&mut self, other: &Self);

    #[must_use]
    fn extended(&self, other: &Self) -> Self
    where
        Self: Sized + Clone,
    {
        let mut extended = self.clone();
        extended.extend(other);
        extended
    }

    fn shift_by_offset(
        &self,
        offset: GridIdx<Self::IndexArray>,
    ) -> GridBoundingBox<Self::IndexArray>
    where
        GridIdx<Self::IndexArray>: Add<Output = GridIdx<Self::IndexArray>> + Clone,
    {
        GridBoundingBox::new_unchecked(self.min_index() + offset.clone(), self.max_index() + offset)
    }
}

impl GridBoundingBoxExt for GridBoundingBox1D {
    fn extend(&mut self, other: &Self) {
        let [self_x_min] = self.min;
        let [other_x_min] = other.min;

        let [self_x_max] = self.max;
        let [other_x_max] = other.max;

        self.min = [self_x_min.min(other_x_min)];
        self.max = [self_x_max.max(other_x_max)];
    }
}

impl GridBoundingBoxExt for GridBoundingBox2D {
    fn extend(&mut self, other: &Self) {
        let [self_y_min, self_x_min] = self.min;
        let [other_y_min, other_x_min] = other.min;

        let [self_y_max, self_x_max] = self.max;
        let [other_y_max, other_x_max] = other.max;

        self.min = [self_y_min.min(other_y_min), self_x_min.min(other_x_min)];
        self.max = [self_y_max.max(other_y_max), self_x_max.max(other_x_max)];
    }
}

impl GridBoundingBoxExt for GridBoundingBox3D {
    fn extend(&mut self, other: &Self) {
        let [self_z_min, self_y_min, self_x_min] = self.min;
        let [other_z_min, other_y_min, other_x_min] = other.min;

        let [self_z_max, self_y_max, self_x_max] = self.max;
        let [other_z_max, other_y_max, other_x_max] = other.max;

        self.min = [
            self_z_min.min(other_z_min),
            self_y_min.min(other_y_min),
            self_x_min.min(other_x_min),
        ];
        self.max = [
            self_z_max.max(other_z_max),
            self_y_max.max(other_y_max),
            self_x_max.max(other_x_max),
        ];
    }
}

impl core::fmt::Display for GridBoundingBox2D {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "GridBoundingBox2D: upper_left [y: {}, x:{}], lower_right [y: {}, x: {}]",
            self.y_max(),
            self.x_min(),
            self.y_min(),
            self.x_max()
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct GridIdx2DIter {
    pub grid_bounds: GridBoundingBox2D,
    pub x_pos: isize,
    pub y_pos: isize,
}

impl GridIdx2DIter {
    pub fn new<B>(grid_bounds: &B) -> Self
    where
        B: GridBounds<IndexArray = [isize; 2]>,
    {
        let grid_bounds =
            GridBoundingBox2D::new_unchecked(grid_bounds.min_index(), grid_bounds.max_index());

        Self {
            grid_bounds,
            x_pos: grid_bounds.x_min(),
            y_pos: grid_bounds.y_min(),
        }
    }

    pub fn reset(&mut self) {
        self.x_pos = self.grid_bounds.x_min();
        self.y_pos = self.grid_bounds.y_min();
    }
}

impl Iterator for GridIdx2DIter {
    type Item = GridIdx2D;

    fn next(&mut self) -> Option<Self::Item> {
        if self.x_pos > self.grid_bounds.x_max() {
            self.x_pos = self.grid_bounds.x_min();
            self.y_pos += 1;
        }

        if self.y_pos > self.grid_bounds.y_max() {
            return None;
        }

        let current = GridIdx2D::new_y_x(self.y_pos, self.x_pos);

        self.x_pos += 1;

        Some(current)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let size = self.grid_bounds.number_of_elements();
        (size, Some(size))
    }
}

/// Method to generate an `Iterator` over all `GridIdx2D` in `GridBounds`
pub fn grid_idx_iter_2d<B>(bounds: &B) -> GridIdx2DIter
where
    B: GridBounds<IndexArray = [isize; 2]>,
{
    GridIdx2DIter::new(bounds)
}

impl Hash for GridBoundingBox2D {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.min.hash(state);
        self.max.hash(state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_grows_by_pixels_per_axis() {
        assert_eq!(
            GridBoundingBox2D::new_min_max(-1, 2, 3, 4)
                .unwrap()
                .grown_by([1, 2]),
            GridBoundingBox2D::new_min_max(-2, 3, 1, 6).unwrap()
        );
    }

    #[test]
    fn grid_bounding_box_new_1d() {
        GridBoundingBox::new([1], [42]).unwrap();
        GridBoundingBox::new([42], [1]).unwrap_err();
    }

    #[test]
    fn grid_bounding_box_new_2d() {
        GridBoundingBox::new([1, 2], [42, 43]).unwrap();
        GridBoundingBox::new([1, 43], [2, 42]).unwrap_err();
    }

    #[test]
    fn grid_bounding_box_new_3d() {
        GridBoundingBox::new([1, 2, 3], [42, 43, 44]).unwrap();
        GridBoundingBox::new([1, 2, 44], [42, 43, 3]).unwrap_err();
    }

    #[test]
    fn grid_bounding_box_1d_grid_size() {
        let bbox = GridBoundingBox1D::new([0], [9]).unwrap();
        assert_eq!(bbox.axis_size(), [10]);
        assert_eq!(bbox.axis_size_x(), 10);
        assert_eq!(bbox.axis_size_y(), 1);
        assert_eq!(bbox.number_of_elements(), 10);
    }

    #[test]
    fn grid_bounding_box_2d_grid_size() {
        let bbox = GridBoundingBox2D::new([0, 0], [9, 9]).unwrap();
        assert_eq!(bbox.axis_size(), [10, 10]);
        assert_eq!(bbox.axis_size_x(), 10);
        assert_eq!(bbox.axis_size_y(), 10);
        assert_eq!(bbox.number_of_elements(), 100);
    }

    #[test]
    fn grid_bounding_box_3d_grid_size() {
        let bbox = GridBoundingBox3D::new([0, 0, 0], [9, 9, 9]).unwrap();
        assert_eq!(bbox.axis_size(), [10, 10, 10]);
        assert_eq!(bbox.axis_size_x(), 10);
        assert_eq!(bbox.axis_size_y(), 10);
        assert_eq!(bbox.number_of_elements(), 1000);
    }

    #[test]
    fn grid_bounding_box_1d_intersection() {
        let a = GridBoundingBox::new([1], [42]).unwrap();
        let b = GridBoundingBox::new([2], [69]).unwrap();
        let c = a.intersection(&b).unwrap();
        assert_eq!(c, GridBoundingBox::new([2], [42]).unwrap());
    }

    #[test]
    fn grid_bounding_box_2d_intersection() {
        let a = GridBoundingBox::new([1, 2], [42, 69]).unwrap();
        let b = GridBoundingBox::new([2, 1], [69, 42]).unwrap();
        let c = a.intersection(&b).unwrap();
        assert_eq!(c, GridBoundingBox::new([2, 2], [42, 42]).unwrap());
    }

    #[test]
    fn grid_bounding_box_3d_intersection() {
        let a = GridBoundingBox::new([1, 2, 3], [42, 69, 666]).unwrap();
        let b = GridBoundingBox::new([3, 2, 1], [69, 666, 42]).unwrap();
        let c = a.intersection(&b).unwrap();
        assert_eq!(c, GridBoundingBox::new([3, 2, 3], [42, 69, 42]).unwrap());
    }

    #[test]
    fn grid_bounding_box_1d_linear_space() {
        let a = GridBoundingBox::new([1], [42]).unwrap();
        let l = a.linear_space_index([2]).unwrap();
        assert_eq!(l, 1);
        a.linear_space_index([43]).unwrap_err();
    }

    #[test]
    fn grid_bounding_box_2d_linear_space() {
        let a = GridBoundingBox::new([1, 1], [42, 42]).unwrap();

        assert_eq!(a.linear_space_index([1, 1]).unwrap(), 0);
        assert_eq!(a.linear_space_index([2, 2]).unwrap(), 43);
        a.linear_space_index([43, 43]).unwrap_err();
    }

    #[test]
    #[allow(clippy::identity_op)]
    fn grid_bounding_box_3d_linear_space() {
        let a = GridBoundingBox::new([1, 1, 1], [42, 42, 42]).unwrap();

        assert_eq!(a.linear_space_index([1, 1, 1]).unwrap(), 0);
        assert_eq!(
            a.linear_space_index([2, 2, 2]).unwrap(),
            1 * 42 * 42 + 1 * 42 + 1
        );
        a.linear_space_index([43, 43, 43]).unwrap_err();
    }

    #[test]
    fn grid_bounding_box_1d_linear_space_and_back() {
        let a = GridBoundingBox::new([1], [42]).unwrap();
        let l = a.linear_space_index_unchecked([2]);
        assert_eq!(l, 1);
        assert_eq!(a.grid_idx_unchecked(l), [2].into());
    }

    #[test]
    fn grid_bounding_box_2d_linear_space_and_back() {
        let a = GridBoundingBox::new([1, 1], [42, 42]).unwrap();
        let l = a.linear_space_index_unchecked([1, 1]);
        assert_eq!(l, 0);
        assert_eq!(a.grid_idx_unchecked(l), [1, 1].into());

        let l2 = a.linear_space_index_unchecked([2, 2]);
        assert_eq!(l2, 43);
        assert_eq!(a.grid_idx_unchecked(l2), [2, 2].into());
    }

    #[test]
    #[allow(clippy::identity_op)]
    fn grid_bounding_box_3d_linear_space_and_back() {
        let a = GridBoundingBox::new([1, 1, 1], [42, 42, 42]).unwrap();
        let l = a.linear_space_index_unchecked([1, 1, 1]);
        assert_eq!(l, 0);
        assert_eq!(a.grid_idx_unchecked(l), [1, 1, 1].into());

        let l2 = a.linear_space_index_unchecked([2, 2, 2]);
        assert_eq!(l2, 1 * 42 * 42 + 1 * 42 + 1);
        assert_eq!(a.grid_idx_unchecked(l2), [2, 2, 2].into());
    }

    #[test]
    fn grid_bounding_box_2d_contains() {
        let a = GridBoundingBox::new([1, 1], [42, 42]).unwrap();
        let b = GridBoundingBox::new([2, 2], [41, 41]).unwrap();
        assert!(a.contains(&b));
        assert!(!b.contains(&a));
    }

    #[test]
    fn extend_1d() {
        let mut a = GridBoundingBox::new([1], [42]).unwrap();
        let b = GridBoundingBox::new([2], [69]).unwrap();
        a.extend(&b);
        assert_eq!(a, GridBoundingBox::new([1], [69]).unwrap());
    }

    #[test]
    fn extend_2d() {
        let mut a = GridBoundingBox::new([1, 2], [42, 69]).unwrap();
        let b = GridBoundingBox::new([2, 1], [69, 42]).unwrap();
        a.extend(&b);
        assert_eq!(a, GridBoundingBox::new([1, 1], [69, 69]).unwrap());
    }

    #[test]
    fn extend_3d() {
        let mut a = GridBoundingBox::new([1, 3, 2], [42, 69, 666]).unwrap();
        let b = GridBoundingBox::new([3, 2, 1], [69, 666, 42]).unwrap();
        a.extend(&b);
        assert_eq!(a, GridBoundingBox::new([1, 2, 1], [69, 666, 666]).unwrap());
    }

    #[test]
    fn grid_idx_iter_2d() {
        let grid_bounds_2d = GridBoundingBox2D::new_unchecked([-1, 1], [2, 4]);
        let grid_idx_iter = GridIdx2DIter::new(&grid_bounds_2d);
        let res: Vec<_> = grid_idx_iter.collect();

        assert_eq!(
            res,
            vec![
                GridIdx2D::new_y_x(-1, 1),
                GridIdx2D::new_y_x(-1, 2),
                GridIdx2D::new_y_x(-1, 3),
                GridIdx2D::new_y_x(-1, 4),
                GridIdx2D::new_y_x(0, 1),
                GridIdx2D::new_y_x(0, 2),
                GridIdx2D::new_y_x(0, 3),
                GridIdx2D::new_y_x(0, 4),
                GridIdx2D::new_y_x(1, 1),
                GridIdx2D::new_y_x(1, 2),
                GridIdx2D::new_y_x(1, 3),
                GridIdx2D::new_y_x(1, 4),
                GridIdx2D::new_y_x(2, 1),
                GridIdx2D::new_y_x(2, 2),
                GridIdx2D::new_y_x(2, 3),
                GridIdx2D::new_y_x(2, 4)
            ]
        );
    }
}
