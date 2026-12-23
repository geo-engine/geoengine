from onnx import TensorProto, OperatorSetIdProto
from onnx.helper import (
    make_model, make_node, make_graph,
    make_tensor, make_tensor_value_info)
from onnx.checker import check_model


# rows of two values; the number of rows is dynamic
X = make_tensor_value_info('X', TensorProto.FLOAT, [None, 2])

# two outputs of different types whose first dimension depends on the data, as those of object detection models:
# the indices of the rows whose first value is greater than the second, and these rows
indices = make_tensor_value_info('indices', TensorProto.INT64, ['M'])
rows = make_tensor_value_info('rows', TensorProto.FLOAT, ['M', 2])

nodes = [
    make_node("Split", inputs=["X"], outputs=["A", "B"], axis=1, num_outputs=2),
    make_node("Greater", ["A", "B"], ["greater"]),
    make_node("Squeeze", ["greater", "axis_1"], ["greater_rows"]),
    make_node("NonZero", ["greater_rows"], ["nonzero"]),
    make_node("Squeeze", ["nonzero", "axis_0"], ["indices"]),
    make_node("Gather", ["X", "indices"], ["rows"], axis=0),
]
initializers = [
    make_tensor("axis_0", TensorProto.INT64, [1], [0]),
    make_tensor("axis_1", TensorProto.INT64, [1], [1]),
]

graph = make_graph(nodes, 'two_outputs', [X], [indices, rows], initializer=initializers)
opset = OperatorSetIdProto(version=21)
# opset 21 needs IR version 10; newer `onnx` packages write versions that ONNX Runtime may not load yet
model = make_model(graph, opset_imports=[opset], ir_version=10)

check_model(model, full_check=True)

with open("test_two_outputs.onnx", "wb") as file:
    file.write(model.SerializeToString())
