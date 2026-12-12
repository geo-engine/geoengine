"""Build an ONNX model that declares a huge input, for the size limit tests.

``Identity`` from ``[1, 5000, 5000, 1]`` to ``[1, 5000, 5000, 1]``: more rows and columns than the
largest tile of 4096.

    cd test_data/ml/onnx && python training_scripts/build_test_huge.py
"""

from onnx import TensorProto, helper
from onnx.checker import check_model


def build():
    shape = [1, 5000, 5000, 1]
    graph = helper.make_graph(
        [helper.make_node("Identity", ["input"], ["prediction"])],
        "test_huge",
        inputs=[helper.make_tensor_value_info("input", TensorProto.FLOAT, shape)],
        outputs=[helper.make_tensor_value_info("prediction", TensorProto.FLOAT, shape)],
    )
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 13)], ir_version=8)
    check_model(model)
    return model


if __name__ == "__main__":
    with open("test_huge.onnx", "wb") as f:
        f.write(build().SerializeToString())
    print("wrote test_huge.onnx")
