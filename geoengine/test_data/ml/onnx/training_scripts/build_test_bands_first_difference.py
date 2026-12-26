from onnx import OperatorSetIdProto, TensorProto
from onnx.checker import check_model
from onnx.helper import make_graph, make_model, make_node, make_tensor, make_tensor_value_info

# Input in the order [batch, bands, y, x], as PyTorch exports it, with dynamic height and width
X = make_tensor_value_info("X", TensorProto.FLOAT, [None, 2, None, None])
Y = make_tensor_value_info("Y", TensorProto.FLOAT, [None, 1, None, None])

# a 1x1 convolution with the weights [1, -1] computes band 0 minus band 1 for each pixel
weights = make_tensor("W", TensorProto.FLOAT, [1, 2, 1, 1], [1.0, -1.0])
conv = make_node("Conv", ["X", "W"], ["Y"], kernel_shape=[1, 1])

graph = make_graph([conv], "bands_first_difference", [X], [Y], initializer=[weights])
# IR version 10 for the ONNX Runtime of `ort`, which reads up to 13
model = make_model(graph, opset_imports=[OperatorSetIdProto(version=21)], ir_version=10)
check_model(model)

with open("test_bands_first_difference.onnx", "wb") as file:
    file.write(model.SerializeToString())
