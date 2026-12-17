# ReTileParameters

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**tile_size** | Option<**Vec<i32>**> | Override the output tile size. If `None`, the configured default tile size is used. A size smaller than the input's reads each input tile once per output tile that overlaps it. | [optional]
**tile_origin** | Option<[**models::Coordinate2D**](Coordinate2D.md)> | Where tile (0, 0) of the output is anchored, in the coordinates of its spatial reference. Snapped to the nearest pixel edge of every grid, e.g. of each overview level, so it need not be a pixel edge. If `None`, the output keeps the tile origin of the input. | [optional]

[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


