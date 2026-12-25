"""Build a non-square ONNX model for the tensor shape tests.

Input ``[1, 64, 128, 3]`` (NHWC: 64 rows, 128 columns, 3 bands) -> output ``[1, 64, 128]``,
the sum of the bands of each pixel.

    cd test_data/ml/onnx && python training_scripts/build_test_non_square.py
"""

import numpy as np
from onnx import TensorProto, helper, numpy_helper
from onnx.checker import check_model


def build():
    axes = numpy_helper.from_array(np.array([3], dtype=np.int64), name="axes")
    graph = helper.make_graph(
        [helper.make_node("ReduceSum", ["input", "axes"], ["prediction"], keepdims=0)],
        "test_non_square",
        inputs=[helper.make_tensor_value_info("input", TensorProto.FLOAT, [1, 64, 128, 3])],
        outputs=[helper.make_tensor_value_info("prediction", TensorProto.FLOAT, [1, 64, 128])],
        initializer=[axes],
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 13)], ir_version=8)
    check_model(model)
    return model


if __name__ == "__main__":
    with open("test_non_square.onnx", "wb") as f:
        f.write(build().SerializeToString())
    print("wrote test_non_square.onnx")
