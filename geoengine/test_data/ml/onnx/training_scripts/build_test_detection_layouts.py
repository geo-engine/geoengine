"""Build tiny ONNX object-detection models in the output layouts of several model families, for
the ``OnnxObjectDetection`` tests of its ``yolo`` and ``boxes`` decoders.

Like ``build_test_detection_pixels.py``, every model reads an NHWC tensor ``[1, 8, 8, 1]`` and
has one candidate per pixel: every pixel with a value at or above the confidence threshold is an
object whose box is centred on the pixel centre ``(x + 0.5, y + 0.5)``, with the pixel value as
its score. The layouts:
  - ``test_detection_packed.onnx``: one output ``[1, 64, 6]`` of ``x1 y1 x2 y2 score class``,
    class 1.0 as float, 3x3 boxes; pixels of 0 give filler rows of score 0 (YOLO26 end-to-end)
  - ``test_detection_three_outputs.onnx``: ``boxes [N, 4]`` (``x1 y1 x2 y2``), ``scores [N]``
    and ``labels`` int64 ``[N]`` of the pixels above 0.5, 3x3 boxes, label 1 for even and 2 for
    odd columns (torchvision)
  - ``test_detection_normalized.onnx``: the best 10 pixels as ``detection_boxes [1, 10, 4]`` of
    ``y1 x1 y2 x2`` normalized to the input, ``detection_scores [1, 10]``,
    ``detection_classes [1, 10]`` of 1.0 and ``num_detections [1]`` as float, the number of
    pixels above 0.5; 3x3 boxes (TF Object Detection API)
  - ``test_detection_candidates_first.onnx``: ``[1, 64, 7]`` of ``cx cy w h objectness class_0
    class_1``, objectness the pixel value, class scores 1 and 0, 3x3 boxes (YOLOv5/v7)
  - ``test_detection_angle.onnx``: ``[1, 6, 64]`` of ``cx cy w h class_0 angle``, 3x1 boxes with
    an angle of pi/2, i.e. 1 pixel wide and 3 high (YOLO-OBB)

The files are written to the current working directory; the sibling ``.onnx`` test models live
in ``test_data/ml/onnx/``, so run from there:
    cd test_data/ml/onnx && python training_scripts/build_test_detection_layouts.py
"""

import numpy as np
from onnx import TensorProto, helper, numpy_helper

SIZE = 8
PIXELS = SIZE * SIZE
YS, XS = (axis.ravel().astype(np.float32) for axis in np.mgrid[0:SIZE, 0:SIZE])


def const(name: str, array: np.ndarray):
    return numpy_helper.from_array(array, name=name)


def corners(size: float = 3.0) -> np.ndarray:
    """``x1 y1 x2 y2`` of each pixel's box, ``[64, 4]``"""
    half = size / 2
    return np.stack([XS + 0.5 - half, YS + 0.5 - half, XS + 0.5 + half, YS + 0.5 + half], axis=1)


def model(name: str, nodes, outputs, initializer):
    graph = helper.make_graph(
        nodes,
        name,
        inputs=[helper.make_tensor_value_info("input", TensorProto.FLOAT, [1, SIZE, SIZE, 1])],
        outputs=[helper.make_tensor_value_info(*output) for output in outputs],
        initializer=initializer,
    )
    return helper.make_model(graph, opset_imports=[helper.make_opsetid("", 13)], ir_version=8)


def packed():
    return model(
        "test_detection_packed",
        [
            helper.make_node("Reshape", ["input", "column"], ["score"]),
            helper.make_node("Concat", ["boxes", "score", "class"], ["rows"], axis=1),
            helper.make_node("Reshape", ["rows", "batch"], ["output"]),
        ],
        [("output", TensorProto.FLOAT, [1, PIXELS, 6])],
        [
            const("boxes", corners().astype(np.float32)),
            const("class", np.ones((PIXELS, 1), dtype=np.float32)),
            const("column", np.array([PIXELS, 1], dtype=np.int64)),
            const("batch", np.array([1, PIXELS, 6], dtype=np.int64)),
        ],
    )


def three_outputs():
    return model(
        "test_detection_three_outputs",
        [
            helper.make_node("Reshape", ["input", "flat"], ["all_scores"]),
            helper.make_node("Greater", ["all_scores", "half"], ["above"]),
            helper.make_node("NonZero", ["above"], ["nonzero"]),
            helper.make_node("Reshape", ["nonzero", "flat_indices"], ["indices"]),
            helper.make_node("Gather", ["all_boxes", "indices"], ["boxes"], axis=0),
            helper.make_node("Gather", ["all_scores", "indices"], ["scores"], axis=0),
            helper.make_node("Gather", ["all_labels", "indices"], ["labels"], axis=0),
        ],
        [
            ("boxes", TensorProto.FLOAT, ["N", 4]),
            ("scores", TensorProto.FLOAT, ["N"]),
            ("labels", TensorProto.INT64, ["N"]),
        ],
        [
            const("all_boxes", corners().astype(np.float32)),
            const("all_labels", (1 + XS % 2).astype(np.int64)),
            const("half", np.array(0.5, dtype=np.float32)),
            const("flat", np.array([PIXELS], dtype=np.int64)),
            const("flat_indices", np.array([-1], dtype=np.int64)),
        ],
    )


def normalized():
    yxyx = corners()[:, [1, 0, 3, 2]] / SIZE
    return model(
        "test_detection_normalized",
        [
            helper.make_node("Reshape", ["input", "flat"], ["all_scores"]),
            helper.make_node("TopK", ["all_scores", "k"], ["best", "indices"]),
            helper.make_node("Gather", ["all_boxes", "indices"], ["best_boxes"], axis=0),
            helper.make_node("Reshape", ["best_boxes", "boxes_shape"], ["detection_boxes"]),
            helper.make_node("Reshape", ["best", "rows_shape"], ["detection_scores"]),
            helper.make_node("Greater", ["best", "half"], ["above"]),
            helper.make_node("Cast", ["above"], ["above_float"], to=TensorProto.FLOAT),
            helper.make_node("ReduceSum", ["above_float"], ["num_detections"], keepdims=1),
        ],
        [
            ("detection_boxes", TensorProto.FLOAT, [1, 10, 4]),
            ("detection_scores", TensorProto.FLOAT, [1, 10]),
            ("detection_classes", TensorProto.FLOAT, [1, 10]),
            ("num_detections", TensorProto.FLOAT, [1]),
        ],
        [
            const("all_boxes", yxyx.astype(np.float32)),
            const("detection_classes", np.ones((1, 10), dtype=np.float32)),
            const("half", np.array(0.5, dtype=np.float32)),
            const("k", np.array([10], dtype=np.int64)),
            const("flat", np.array([PIXELS], dtype=np.int64)),
            const("boxes_shape", np.array([1, 10, 4], dtype=np.int64)),
            const("rows_shape", np.array([1, 10], dtype=np.int64)),
        ],
    )


def candidates_first():
    centres = np.stack([XS + 0.5, YS + 0.5, np.full(PIXELS, 3.0), np.full(PIXELS, 3.0)], axis=1)
    classes = np.stack([np.ones(PIXELS), np.zeros(PIXELS)], axis=1)
    return model(
        "test_detection_candidates_first",
        [
            helper.make_node("Reshape", ["input", "column"], ["objectness"]),
            helper.make_node("Concat", ["boxes", "objectness", "classes"], ["rows"], axis=1),
            helper.make_node("Reshape", ["rows", "batch"], ["output"]),
        ],
        [("output", TensorProto.FLOAT, [1, PIXELS, 7])],
        [
            const("boxes", centres.astype(np.float32)),
            const("classes", classes.astype(np.float32)),
            const("column", np.array([PIXELS, 1], dtype=np.int64)),
            const("batch", np.array([1, PIXELS, 7], dtype=np.int64)),
        ],
    )


def angle():
    boxes = np.stack([XS + 0.5, YS + 0.5, np.full(PIXELS, 3.0), np.full(PIXELS, 1.0)])
    return model(
        "test_detection_angle",
        [
            helper.make_node("Reshape", ["input", "row"], ["class_0"]),
            helper.make_node("Concat", ["boxes", "class_0", "angle"], ["channels"], axis=0),
            helper.make_node("Reshape", ["channels", "batch"], ["output"]),
        ],
        [("output", TensorProto.FLOAT, [1, 6, PIXELS])],
        [
            const("boxes", boxes.astype(np.float32)),
            const("angle", np.full((1, PIXELS), np.pi / 2, dtype=np.float32)),
            const("row", np.array([1, PIXELS], dtype=np.int64)),
            const("batch", np.array([1, 6, PIXELS], dtype=np.int64)),
        ],
    )


if __name__ == "__main__":
    for build in [packed, three_outputs, normalized, candidates_first, angle]:
        m = build()
        file_name = f"{m.graph.name}.onnx"
        with open(file_name, "wb") as f:
            f.write(m.SerializeToString())
        print(f"wrote {file_name}")
