//! Turns the outputs of a detection model into [`Detection`]s, plus the non-maximum suppression.
//!
//! `yolo` reads raw candidates of one output, `[channels, N]` (YOLOv8/11/26) or `[N, channels]`
//! (YOLOv5/v7): the box `cx cy w h`, an objectness if the model has one, one score per class and an
//! angle in radians if the boxes are rotated. `boxes` reads rows of finished detections, their
//! columns spread over one or more outputs.

use crate::machine_learning::{
    DetectionColumn, DetectionOutput, MachineLearningError,
    error::{DetectionRowsDiffer, UnsupportedDetectionOutput, UnsupportedDetectionOutputShape},
};
use geo::{Area, BooleanOps, Coord, LineString, Polygon};
use snafu::ensure;

/// The most candidates that enter the non-maximum suppression, the best by score. Its worst case,
/// all of one class and none overlapping, takes 0.5 s in release (2 s at Ultralytics' 30 000).
const MAX_NMS_CANDIDATES: usize = 15_000;

/// A detected box in pixels of the model input: its centre, size and rotation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Detection {
    pub class: i64,
    pub score: f32,
    pub centre: Coord<f32>,
    pub width: f32,
    pub height: f32,
    /// in radians, from the x axis towards the y axis of the pixels, 0 for upright boxes
    pub angle: f32,
}

impl Detection {
    /// The corners, from the upper left one clockwise for an angle of 0, rotated around the
    /// centre as YOLO-OBB does.
    pub fn corners(&self) -> [Coord<f32>; 4] {
        let (sin, cos) = self.angle.sin_cos();
        let half_width = Coord {
            x: self.width / 2. * cos,
            y: self.width / 2. * sin,
        };
        let half_height = Coord {
            x: -self.height / 2. * sin,
            y: self.height / 2. * cos,
        };
        [
            self.centre - half_width - half_height,
            self.centre + half_width - half_height,
            self.centre + half_width + half_height,
            self.centre - half_width + half_height,
        ]
    }

    /// The upper left and lower right corner of the enclosing upright box.
    pub fn bounds(&self) -> [Coord<f32>; 2] {
        self.corners()
            .iter()
            .fold([self.centre, self.centre], |[min, max], corner| {
                [
                    Coord {
                        x: min.x.min(corner.x),
                        y: min.y.min(corner.y),
                    },
                    Coord {
                        x: max.x.max(corner.x),
                        y: max.y.max(corner.y),
                    },
                ]
            })
    }

    fn polygon(&self) -> Polygon<f64> {
        let corners = self
            .corners()
            .map(|corner| (f64::from(corner.x), f64::from(corner.y)));
        Polygon::new(LineString::from(corners.to_vec()), vec![])
    }

    /// The detection with its box and size multiplied by `scale`, e.g. from normalized to pixels.
    #[must_use]
    pub fn scaled(self, scale: Coord<f32>) -> Self {
        Self {
            centre: Coord {
                x: self.centre.x * scale.x,
                y: self.centre.y * scale.y,
            },
            width: self.width * scale.x,
            height: self.height * scale.y,
            ..self
        }
    }

    /// Whether the box and the score are finite and the box is not empty.
    fn is_valid(&self) -> bool {
        [self.score, self.centre.x, self.centre.y, self.angle]
            .iter()
            .all(|value| value.is_finite())
            && [self.width, self.height]
                .iter()
                .all(|size| size.is_finite() && *size > 0.)
    }
}

/// The values of a model output, as `f32`, and its shape as the worker returned it.
#[derive(Debug, Clone, PartialEq)]
pub struct OutputValues {
    pub shape: Vec<i64>,
    pub values: Vec<f32>,
}

/// Decodes every valid candidate of a raw YOLO output with its best class, a value of `classes`.
pub fn decode_yolo(
    output: &OutputValues,
    classes: &[u8],
    objectness: bool,
    angle: bool,
) -> Result<Vec<Detection>, MachineLearningError> {
    let channels = 4 + usize::from(objectness) + classes.len() + usize::from(angle);
    let unsupported = || {
        UnsupportedDetectionOutputShape {
            shape: output.shape.clone(),
            expected_channels: channels,
        }
        .build()
    };
    let [rows, columns] = match output.shape.as_slice() {
        [leading @ .., rows, columns] if leading.iter().all(|&dimension| dimension == 1) => {
            [*rows, *columns].map(|dimension| dimension as usize)
        }
        _ => return Err(unsupported()),
    };
    let channels_first = match (rows == channels, columns == channels) {
        (true, false) => true,
        (false, true) => false,
        _ => return Err(unsupported()),
    };
    let candidates = if channels_first { columns } else { rows };
    let class_offset = 4 + usize::from(objectness);

    Ok((0..candidates)
        .filter_map(|candidate| {
            let get = |channel: usize| {
                output.values[if channels_first {
                    channel * candidates + candidate
                } else {
                    candidate * channels + channel
                }]
            };
            // the first class wins a tie
            let (class, class_score) = classes
                .iter()
                .enumerate()
                .map(|(index, &class)| (class, get(class_offset + index)))
                .filter(|(_, score)| !score.is_nan())
                .reduce(|best, next| if next.1 > best.1 { next } else { best })?;
            let score = if objectness {
                get(4) * class_score
            } else {
                class_score
            };
            let detection = Detection {
                class: i64::from(class),
                score,
                centre: Coord {
                    x: get(0),
                    y: get(1),
                },
                width: get(2),
                height: get(3),
                angle: if angle { get(channels - 1) } else { 0. },
            };
            detection.is_valid().then_some(detection)
        })
        .collect())
}

/// Decodes the valid rows of the `outputs`, which have the columns of `description` in its order.
/// `count`, if any, says how many rows are valid. Without a class column, every row is class 0.
pub fn decode_boxes(
    description: &[DetectionOutput],
    outputs: &[OutputValues],
    count: Option<f32>,
) -> Result<Vec<Detection>, MachineLearningError> {
    let rows = description
        .iter()
        .zip(outputs)
        .map(|(output, values)| rows(output, values))
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        rows.windows(2).all(|pair| pair[0] == pair[1]),
        DetectionRowsDiffer { rows }
    );
    let valid_rows = rows.first().copied().unwrap_or(0);
    let valid_rows = count.map_or(valid_rows, |count| valid_rows.min(count.max(0.) as usize));

    let has = |column: DetectionColumn| {
        description
            .iter()
            .any(|output| output.columns.contains(&column))
    };
    let (corners, class) = (has(DetectionColumn::X1), has(DetectionColumn::Class));

    Ok((0..valid_rows)
        .filter_map(|row| {
            // `Ignore` is the last column, it has no value
            let mut value = [f32::NAN; DetectionColumn::Ignore as usize];
            for (output, values) in description.iter().zip(outputs) {
                for (index, &column) in output.columns.iter().enumerate() {
                    if column != DetectionColumn::Ignore {
                        value[column as usize] = values.values[row * output.columns.len() + index];
                    }
                }
            }
            let get = |column: DetectionColumn| value[column as usize];
            let (centre, width, height) = if corners {
                let (x1, y1, x2, y2) = (
                    get(DetectionColumn::X1),
                    get(DetectionColumn::Y1),
                    get(DetectionColumn::X2),
                    get(DetectionColumn::Y2),
                );
                (
                    Coord {
                        x: f32::midpoint(x1, x2),
                        y: f32::midpoint(y1, y2),
                    },
                    x2 - x1,
                    y2 - y1,
                )
            } else {
                (
                    Coord {
                        x: get(DetectionColumn::Cx),
                        y: get(DetectionColumn::Cy),
                    },
                    get(DetectionColumn::W),
                    get(DetectionColumn::H),
                )
            };
            let class_value = if class {
                get(DetectionColumn::Class)
            } else {
                0.
            };
            let detection = Detection {
                class: class_value.round() as i64,
                score: get(DetectionColumn::Score),
                centre,
                width,
                height,
                angle: 0.,
            };
            (class_value.is_finite() && detection.is_valid()).then_some(detection)
        })
        .collect())
}

/// The rows of an output of `[rows, columns]`, or `[rows]` for one column, after leading ones.
fn rows(output: &DetectionOutput, values: &OutputValues) -> Result<usize, MachineLearningError> {
    let columns = output.columns.len();
    let ones = |dimensions: &[i64]| dimensions.iter().all(|&dimension| dimension == 1);
    let rows = match values.shape.as_slice() {
        [leading @ .., rows] if columns == 1 && ones(leading) => Some(*rows),
        [leading @ .., rows, last] if *last == columns as i64 && ones(leading) => Some(*rows),
        _ => None,
    };
    rows.and_then(|rows| usize::try_from(rows).ok())
        .ok_or_else(|| {
            UnsupportedDetectionOutput {
                name: output.name.clone(),
                shape: values.shape.clone(),
                columns,
            }
            .build()
        })
}

/// Greedy non-maximum suppression per class over the best [`MAX_NMS_CANDIDATES`] by score.
///
/// Returns the kept detections in their input order.
pub fn nms(detections: &[Detection], iou_threshold: f32) -> Vec<Detection> {
    let mut order: Vec<usize> = (0..detections.len()).collect();
    order.sort_by(|&a, &b| detections[b].score.total_cmp(&detections[a].score));
    order.truncate(MAX_NMS_CANDIDATES);
    // once per box, not per pair
    let bounds = detections.iter().map(Detection::bounds).collect::<Vec<_>>();

    let mut keep: Vec<usize> = Vec::new();
    for i in order {
        let suppressed = keep.iter().any(|&k| {
            detections[k].class == detections[i].class
                && iou(&detections[k], bounds[k], &detections[i], bounds[i]) > iou_threshold
        });
        if !suppressed {
            keep.push(i);
        }
    }
    keep.sort_unstable();
    keep.into_iter().map(|i| detections[i]).collect()
}

/// Intersection-over-union of two boxes, rotated or not, with their [`Detection::bounds`].
fn iou(
    a: &Detection,
    [a_min, a_max]: [Coord<f32>; 2],
    b: &Detection,
    [b_min, b_max]: [Coord<f32>; 2],
) -> f32 {
    let enclosing = (a_max.x.min(b_max.x) - a_min.x.max(b_min.x)).max(0.)
        * (a_max.y.min(b_max.y) - a_min.y.max(b_min.y)).max(0.);
    let intersection = if (a.angle == 0. && b.angle == 0.) || enclosing == 0. {
        enclosing
    } else {
        a.polygon().intersection(&b.polygon()).unsigned_area() as f32
    };
    let union = a.width * a.height + b.width * b.height - intersection;
    if union > 0. { intersection / union } else { 0. }
}

#[cfg(test)]
mod tests {
    use super::*;
    use DetectionColumn::{Class, Cx, Cy, H, Ignore, Score, W, X1, X2, Y1, Y2};
    use std::f32::consts::FRAC_PI_2;

    fn detection(class: i64, score: f32, x1: f32) -> Detection {
        Detection {
            class,
            score,
            centre: Coord {
                x: x1 + 25.,
                y: 100.,
            },
            width: 50.,
            height: 50.,
            angle: 0.,
        }
    }

    fn overlap(a: &Detection, b: &Detection) -> f32 {
        iou(a, a.bounds(), b, b.bounds())
    }

    fn output(shape: &[i64], values: &[f32]) -> OutputValues {
        OutputValues {
            shape: shape.to_vec(),
            values: values.to_vec(),
        }
    }

    fn described(name: &str, columns: &[DetectionColumn]) -> DetectionOutput {
        DetectionOutput {
            name: name.to_string(),
            columns: columns.to_vec(),
        }
    }

    fn assert_box(detection: &Detection, [x, y, width, height]: [f32; 4]) {
        let actual = [
            detection.centre.x,
            detection.centre.y,
            detection.width,
            detection.height,
        ];
        assert!(
            actual
                .iter()
                .zip([x, y, width, height])
                .all(|(a, e)| (a - e).abs() < 1e-4),
            "{actual:?}"
        );
    }

    #[test]
    fn it_decodes_yolo_channels_first_and_after_leading_ones() {
        // channels: cx, cy, w, h, class 0 score; two candidates
        let values = [100.0, 110.0, 100.0, 100.0, 50.0, 50.0, 50.0, 50.0, 0.9, 0.8];
        for shape in [[5, 2].as_slice(), &[1, 5, 2]] {
            let dets = decode_yolo(&output(shape, &values), &[7], false, false).unwrap();
            assert_eq!(dets.len(), 2);
            assert_eq!(dets[0].class, 7);
            assert_box(&dets[0], [100., 100., 50., 50.]);
            assert!((dets[0].score - 0.9).abs() < 1e-4);
            assert!((dets[1].score - 0.8).abs() < 1e-4);
            assert!(dets[0].angle.abs() < f32::EPSILON);
        }
    }

    #[test]
    fn it_decodes_yolo_candidates_first_with_objectness() {
        // two candidates of cx, cy, w, h, objectness, class 0, class 1
        let values = [
            10., 20., 4., 6., 0.5, 0.2, 0.8, //
            30., 40., 2., 2., 1.0, 0.9, 0.1,
        ];
        let dets = decode_yolo(&output(&[1, 2, 7], &values), &[0, 1], true, false).unwrap();
        assert_eq!(dets.len(), 2);
        assert_eq!((dets[0].class, dets[1].class), (1, 0));
        assert!((dets[0].score - 0.4).abs() < 1e-4);
        assert_box(&dets[1], [30., 40., 2., 2.]);
    }

    #[test]
    fn it_decodes_the_angle_of_yolo_as_the_last_channel() {
        let values = [10., 20., 4., 6., 0.9, 0.5];
        let dets = decode_yolo(&output(&[1, 6, 1], &values), &[0], false, true).unwrap();
        assert!((dets[0].angle - 0.5).abs() < 1e-6);
    }

    #[test]
    fn it_rejects_yolo_outputs_without_a_single_channel_axis() {
        // 5 channels on both axes, and on none
        assert!(decode_yolo(&output(&[5, 5], &[0.; 25]), &[0], false, false).is_err());
        assert!(decode_yolo(&output(&[4, 6], &[0.; 24]), &[0], false, false).is_err());
        assert!(decode_yolo(&output(&[2, 5, 2], &[0.; 20]), &[0], false, false).is_err());
    }

    #[test]
    fn it_drops_yolo_boxes_and_scores_that_are_not_finite_or_empty() {
        // six candidates: a NaN centre, an infinite width, a NaN score, an infinite score, a
        // width of 0, valid
        let (nan, inf) = (f32::NAN, f32::INFINITY);
        let values = [
            nan, 1.0, 1.0, 1.0, 1.0, 1.0, // cx
            1.0, 1.0, 1.0, 1.0, 1.0, 1.0, // cy
            1.0, inf, 1.0, 1.0, 0.0, 1.0, // w
            1.0, 1.0, 1.0, 1.0, 1.0, 1.0, // h
            0.9, 0.9, nan, inf, 0.9, 0.9, // class 0
        ];
        let dets = decode_yolo(&output(&[5, 6], &values), &[0], false, false).unwrap();
        assert_eq!(dets.len(), 1);
    }

    #[test]
    fn it_decodes_packed_boxes() {
        // x1 y1 x2 y2 score class, a batch of 1
        let values = [0., 0., 4., 2., 0.9, 3., 10., 10., 12., 16., 0.1, 1.];
        let dets = decode_boxes(
            &[described("out", &[X1, Y1, X2, Y2, Score, Class])],
            &[output(&[1, 2, 6], &values)],
            None,
        )
        .unwrap();
        assert_eq!(dets.len(), 2);
        assert_box(&dets[0], [2., 1., 4., 2.]);
        assert_eq!((dets[0].class, dets[1].class), (3, 1));
        assert!((dets[1].score - 0.1).abs() < 1e-6);
    }

    #[test]
    fn it_decodes_boxes_spread_over_outputs_in_any_order() {
        let dets = decode_boxes(
            &[
                described("scores", &[Score]),
                described("boxes", &[Y1, X1, Y2, X2]),
                described("labels", &[Class]),
                described("extra", &[Ignore, Ignore]),
            ],
            &[
                output(&[2], &[0.9, 0.8]),
                output(&[2, 4], &[0., 0., 2., 4., 1., 1., 3., 3.]),
                output(&[2, 1], &[1., 2.]),
                output(&[1, 2, 2], &[5., 5., 5., 5.]),
            ],
            None,
        )
        .unwrap();
        assert_box(&dets[0], [2., 1., 4., 2.]);
        assert_eq!((dets[0].class, dets[1].class), (1, 2));
    }

    #[test]
    fn it_decodes_boxes_by_centre_without_a_class_up_to_the_count() {
        let values = [5., 5., 2., 2., 0.9, 1., 1., 1., 1., 0.8, 0., 0., 0., 0., 0.];
        let description = [described("out", &[Cx, Cy, W, H, Score])];
        let dets = decode_boxes(&description, &[output(&[3, 5], &values)], Some(2.)).unwrap();
        assert_eq!(dets.len(), 2);
        assert_eq!(dets[0].class, 0);
        assert_box(&dets[0], [5., 5., 2., 2.]);
        // a count above the rows reads all of them, the last one is empty
        let dets = decode_boxes(&description, &[output(&[3, 5], &values)], Some(10.)).unwrap();
        assert_eq!(dets.len(), 2);
    }

    #[test]
    fn it_rejects_boxes_of_other_shapes_and_rows() {
        let description = [
            described("boxes", &[X1, Y1, X2, Y2]),
            described("s", &[Score]),
        ];
        let boxes = output(&[1, 4], &[0., 0., 1., 1.]);
        // two rows of scores for one box
        assert!(
            decode_boxes(
                &description,
                &[boxes.clone(), output(&[2], &[0.5, 0.5])],
                None
            )
            .is_err()
        );
        // a batch of two
        assert!(
            decode_boxes(
                &description,
                &[output(&[2, 1, 4], &[0.; 8]), output(&[1], &[0.5])],
                None
            )
            .is_err()
        );
        // five columns for four
        assert!(
            decode_boxes(
                &description,
                &[output(&[1, 5], &[0.; 5]), output(&[1], &[0.5])],
                None
            )
            .is_err()
        );
        assert!(decode_boxes(&description, &[boxes, output(&[1], &[0.5])], None).is_ok());
    }

    #[test]
    fn it_scales_normalized_boxes() {
        let scaled = detection(0, 1., 0.).scaled(Coord { x: 2., y: 0.5 });
        assert_box(&scaled, [50., 50., 100., 25.]);
    }

    #[test]
    fn it_rotates_the_corners_around_the_centre() {
        let mut rotated = detection(0, 1., 0.);
        rotated.width = 4.;
        rotated.height = 2.;
        rotated.centre = Coord { x: 0., y: 0. };
        let upright = rotated.corners();
        assert_eq!(upright[0], Coord { x: -2., y: -1. });
        assert_eq!(upright[2], Coord { x: 2., y: 1. });
        rotated.angle = FRAC_PI_2;
        // the width now runs along y
        let corners = rotated.corners();
        assert!((corners[0].x - 1.).abs() < 1e-5 && (corners[0].y + 2.).abs() < 1e-5);
    }

    #[test]
    fn nms_suppresses_overlapping_same_class() {
        let dets = [detection(0, 0.8, 85.0), detection(0, 0.9, 75.0)];
        assert_eq!(nms(&dets, 0.3), vec![dets[1]]);
    }

    #[test]
    fn nms_keeps_different_classes() {
        let dets = [detection(0, 0.9, 75.0), detection(1, 0.8, 75.0)];
        assert_eq!(nms(&dets, 0.3), dets.to_vec());
    }

    #[test]
    fn nms_considers_only_the_best_candidates() {
        // the worst candidate overlaps no other, but is not among the best
        let mut dets = vec![detection(0, 0.9, 0.0); MAX_NMS_CANDIDATES];
        dets.push(detection(0, 0.1, 1000.0));
        assert_eq!(nms(&dets, 0.5), vec![dets[0]]);
    }

    #[test]
    fn iou_disjoint_is_zero() {
        assert!(overlap(&detection(0, 1.0, 0.0), &detection(0, 1.0, 100.0)).abs() < 1e-9);
    }

    #[test]
    fn iou_identical_is_one() {
        let a = detection(0, 1.0, 0.0);
        assert!((overlap(&a, &a) - 1.0).abs() < 1e-4);
        let rotated = Detection { angle: 0.3, ..a };
        assert!((overlap(&rotated, &rotated) - 1.0).abs() < 1e-4);
    }

    #[test]
    fn it_intersects_rotated_boxes_of_the_same_centre_in_the_square_of_the_short_side() {
        let long = Detection {
            width: 10.,
            height: 2.,
            ..detection(0, 1., 0.)
        };
        let across = Detection {
            angle: FRAC_PI_2,
            ..long
        };
        // 4 of 20 + 20 - 4
        assert!(
            (overlap(&long, &across) - 4. / 36.).abs() < 1e-4,
            "{}",
            overlap(&long, &across)
        );
    }

    #[test]
    fn nms_keeps_long_diagonal_neighbours_whose_enclosing_boxes_overlap() {
        // two 100 × 4 boxes along the diagonal, 6 pixels apart across it
        let along = Detection {
            class: 0,
            score: 0.9,
            centre: Coord { x: 50., y: 50. },
            width: 100.,
            height: 4.,
            angle: std::f32::consts::FRAC_PI_4,
        };
        let shift = 6. / std::f32::consts::SQRT_2;
        let neighbour = Detection {
            score: 0.8,
            centre: Coord {
                x: 50. + shift,
                y: 50. - shift,
            },
            ..along
        };
        let axis_aligned = |detection: Detection| {
            let [min, max] = detection.bounds();
            Detection {
                centre: Coord {
                    x: f32::midpoint(min.x, max.x),
                    y: f32::midpoint(min.y, max.y),
                },
                width: max.x - min.x,
                height: max.y - min.y,
                angle: 0.,
                ..detection
            }
        };
        assert!(overlap(&axis_aligned(along), &axis_aligned(neighbour)) > 0.5);
        assert!(overlap(&along, &neighbour).abs() < 1e-6);
        assert_eq!(nms(&[along, neighbour], 0.5), vec![along, neighbour]);
    }
}
