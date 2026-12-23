//! Turns the raw output of a YOLO detection model into [`Detection`]s, plus NMS.
//!
//! The output is channel-major `[C, N]`, i.e. `output[c * N + n]` is candidate `n`'s value of
//! channel `c`: the box `x_center, y_center, width, height` in input pixels, the objectness if the
//! model has one (YOLOv5/v6/v7, not YOLOv8/v9/11), then one score per class. Exports with
//! built-in NMS, e.g. the end-to-end export of `YOLOv10`, have another layout.

/// The most candidates that enter the non-maximum suppression, the best by score. Its worst case,
/// all of one class and none overlapping, takes 0.5 s in release (2 s at Ultralytics' 30 000).
const MAX_NMS_CANDIDATES: usize = 15_000;

/// A single object detection in input-image pixel coordinates.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Detection {
    pub class_id: u32,
    pub score: f32,
    pub x1: f32,
    pub y1: f32,
    pub x2: f32,
    pub y2: f32,
}

/// The number of channels of a model output.
pub fn num_channels(num_classes: usize, objectness: bool) -> usize {
    4 + usize::from(objectness) + num_classes
}

/// Whether an output of `shape` is `[channels, N]` after leading dimensions of 1.
pub fn output_fits(shape: &[i64], channels: usize) -> bool {
    matches!(shape, [.., c, _] if *c == channels as i64)
        && shape.iter().rev().skip(2).all(|&dimension| dimension == 1)
}

/// Decodes every candidate whose box and score are finite, with its best class.
pub fn decode_yolo(output: &[f32], num_classes: usize, objectness: bool) -> Vec<Detection> {
    let candidates = output.len() / num_channels(num_classes, objectness);
    let class_offset = 4 + usize::from(objectness);

    (0..candidates)
        .filter_map(|candidate| {
            let get = |channel: usize| output[channel * candidates + candidate];
            // the first class wins a tie
            let (class_id, class_score) = (0..num_classes)
                .map(|class| (class, get(class_offset + class)))
                .filter(|(_, score)| !score.is_nan())
                .reduce(|best, next| if next.1 > best.1 { next } else { best })?;
            let score = if objectness {
                get(4) * class_score
            } else {
                class_score
            };
            let (x_center, y_center, width, height) = (get(0), get(1), get(2), get(3));
            let finite = [score, x_center, y_center, width, height]
                .iter()
                .all(|value| value.is_finite());
            finite.then_some(Detection {
                class_id: class_id as u32,
                score,
                x1: x_center - width / 2.,
                y1: y_center - height / 2.,
                x2: x_center + width / 2.,
                y2: y_center + height / 2.,
            })
        })
        .collect()
}

/// Greedy non-maximum suppression per class over the best [`MAX_NMS_CANDIDATES`] by score.
///
/// Returns the kept detections in their input order.
pub fn nms(detections: &[Detection], iou_threshold: f32) -> Vec<Detection> {
    let mut order: Vec<usize> = (0..detections.len()).collect();
    order.sort_by(|&a, &b| detections[b].score.total_cmp(&detections[a].score));
    order.truncate(MAX_NMS_CANDIDATES);

    let mut keep: Vec<usize> = Vec::new();
    for i in order {
        let suppressed = keep.iter().any(|&k| {
            detections[k].class_id == detections[i].class_id
                && bbox_iou(&detections[k], &detections[i]) > iou_threshold
        });
        if !suppressed {
            keep.push(i);
        }
    }
    keep.sort_unstable();
    keep.into_iter().map(|i| detections[i]).collect()
}

/// Intersection-over-union of two axis-aligned boxes.
fn bbox_iou(a: &Detection, b: &Detection) -> f32 {
    let ix1 = a.x1.max(b.x1);
    let iy1 = a.y1.max(b.y1);
    let ix2 = a.x2.min(b.x2);
    let iy2 = a.y2.min(b.y2);
    let inter_w = (ix2 - ix1).max(0.0);
    let inter_h = (iy2 - iy1).max(0.0);
    let inter = inter_w * inter_h;
    let area_a = (a.x2 - a.x1).max(0.0) * (a.y2 - a.y1).max(0.0);
    let area_b = (b.x2 - b.x1).max(0.0) * (b.y2 - b.y1).max(0.0);
    let union = area_a + area_b - inter;
    if union > 0.0 { inter / union } else { 0.0 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detection(class_id: u32, score: f32, x1: f32) -> Detection {
        Detection {
            class_id,
            score,
            x1,
            y1: 75.0,
            x2: x1 + 50.0,
            y2: 125.0,
        }
    }

    #[test]
    fn it_fits_outputs_of_channels_after_leading_ones() {
        assert!(output_fits(&[6, 64], 6));
        assert!(output_fits(&[1, 6, 64], 6));
        assert!(!output_fits(&[2, 6, 64], 6));
        assert!(!output_fits(&[1, 64, 6], 6));
        assert!(!output_fits(&[64], 6));
    }

    #[test]
    fn decode_center_single_class() {
        // channels: x_center, y_center, width, height, class 0 score; two candidates
        let out = [100.0, 110.0, 100.0, 100.0, 50.0, 50.0, 50.0, 50.0, 0.9, 0.8];
        let dets = decode_yolo(&out, 1, false);
        assert_eq!(dets.len(), 2);
        assert_eq!(dets[0].class_id, 0);
        assert!((dets[0].x1 - 75.0).abs() < 1e-4);
        assert!((dets[0].y1 - 75.0).abs() < 1e-4);
        assert!((dets[0].x2 - 125.0).abs() < 1e-4);
        assert!((dets[0].y2 - 125.0).abs() < 1e-4);
        assert!((dets[0].score - 0.9).abs() < 1e-4);
        assert!((dets[1].score - 0.8).abs() < 1e-4);
    }

    #[test]
    fn decode_objectness_multiplies_score() {
        let dets = decode_yolo(&[100.0, 100.0, 50.0, 50.0, 0.5, 0.8], 1, true);
        assert_eq!(dets.len(), 1);
        assert!((dets[0].score - 0.4).abs() < 1e-4);
    }

    #[test]
    fn decode_drops_boxes_and_scores_that_are_not_finite() {
        // five candidates: a NaN centre, an infinite width, a NaN score, an infinite score, valid
        let (nan, inf) = (f32::NAN, f32::INFINITY);
        let out = [
            nan, 1.0, 1.0, 1.0, 1.0, // x_center
            1.0, 1.0, 1.0, 1.0, 1.0, // y_center
            1.0, inf, 1.0, 1.0, 1.0, // width
            1.0, 1.0, 1.0, 1.0, 1.0, // height
            0.9, 0.9, nan, inf, 0.9, // class 0
        ];
        let dets = decode_yolo(&out, 1, false);
        assert_eq!(dets.len(), 1);
        assert!((dets[0].x1 - 0.5).abs() < 1e-4);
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
        assert!(bbox_iou(&detection(0, 1.0, 0.0), &detection(0, 1.0, 100.0)).abs() < 1e-9);
    }

    #[test]
    fn iou_identical_is_one() {
        let a = detection(0, 1.0, 0.0);
        assert!((bbox_iou(&a, &a) - 1.0).abs() < 1e-4);
    }
}
