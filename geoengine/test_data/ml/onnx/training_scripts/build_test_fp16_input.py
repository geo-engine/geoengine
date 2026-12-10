# A model with an input that Geo Engine cannot feed (FP16), so that the inference worker rejects it.
from onnx import TensorProto, OperatorSetIdProto
from onnx.helper import make_model, make_node, make_graph, make_tensor_value_info
from onnx.checker import check_model

X = make_tensor_value_info('X', TensorProto.FLOAT16, [None, 2])
Y = make_tensor_value_info('Y', TensorProto.FLOAT, [None, 2])

graph = make_graph([make_node('Cast', ['X'], ['Y'], to=TensorProto.FLOAT)], 'fp16_input', [X], [Y])
# opset 21 needs IR version 10; newer `onnx` packages write versions that ONNX Runtime may not load yet
model = make_model(graph, opset_imports=[OperatorSetIdProto(version=21)], ir_version=10)
check_model(model, full_check=True)

with open("test_fp16_input.onnx", "wb") as file:
    file.write(model.SerializeToString())
