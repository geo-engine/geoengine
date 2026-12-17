"""Build a tiny data-dependent ONNX object-detection model for the
``OnnxObjectDetection`` window tests.

The operator feeds the model an NHWC tensor ``[1, 8, 8, 1]``. The model has one
candidate per pixel, in YOLOv8 layout (no objectness) with two classes:
  - box: centre at the pixel centre ``(x + 0.5, y + 0.5)``, width and height 3
  - class 0 score: the pixel value
  - class 1 score: 0
So every pixel with a value at or above the confidence threshold is an "object"
whose 3x3 box is centred on it. The output is channel-major ``[6, 64]``.

The file is written to the current working directory; the sibling ``.onnx`` test
models live in ``test_data/ml/onnx/``, so run from there:
    cd test_data/ml/onnx && python training_scripts/build_test_detection_pixels.py
"""

import numpy as np
from onnx import TensorProto, helper, numpy_helper

SIZE = 8


def build():
    ys, xs = np.mgrid[0:SIZE, 0:SIZE]
    boxes = np.stack(
        [
            xs.ravel() + 0.5,
            ys.ravel() + 0.5,
            np.full(SIZE * SIZE, 3.0),
            np.full(SIZE * SIZE, 3.0),
        ]
    ).astype(np.float32)
    boxes = numpy_helper.from_array(boxes, name="boxes")
    class_1 = numpy_helper.from_array(
        np.zeros((1, SIZE * SIZE), dtype=np.float32), name="class_1"
    )
    shape = numpy_helper.from_array(
        np.array([1, SIZE * SIZE], dtype=np.int64), name="shape"
    )

    nodes = [
        helper.make_node("Reshape", ["input", "shape"], ["class_0"]),
        helper.make_node("Concat", ["boxes", "class_0", "class_1"], ["output"], axis=0),
    ]

    graph = helper.make_graph(
        nodes,
        "test_detection_pixels",
        inputs=[
            helper.make_tensor_value_info(
                "input", TensorProto.FLOAT, [1, SIZE, SIZE, 1]
            )
        ],
        outputs=[
            helper.make_tensor_value_info(
                "output", TensorProto.FLOAT, [6, SIZE * SIZE]
            )
        ],
        initializer=[boxes, class_1, shape],
    )

    return helper.make_model(
        graph, opset_imports=[helper.make_opsetid("", 13)], ir_version=8
    )


if __name__ == "__main__":
    m = build()
    with open("test_detection_pixels.onnx", "wb") as f:
        f.write(m.SerializeToString())
    print("wrote test_detection_pixels.onnx")
