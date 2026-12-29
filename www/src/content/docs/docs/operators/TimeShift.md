---
title: Time Shift
---

The `TimeShift` operator allows retrieving data temporally relative to the actual [`QueryRectangle`](/docs/datatypes/queryrectangle).
It shifts the query rectangle by a given amount of time and modifies the result data accordingly.
Users have two options for specifying the time shift:

1. Relative shift – shift relatively to the query rectangle, e.g., one month or one year to the past.
   This can be useful for comparing multiple points in time relative to the query rectangle.
2. Absolute shift – change query rectangle to a fixed temporal reference, e.g., January 2014.
   This can be used to compare data in the query rectangle's time to a fixed point of reference.

The output is either a stream of raster data or a stream of vector data depending on the input.

An example usage scenario is to compare the current time with the previous time of the same raster data.
For instance, a raster source outputs monthly data aggregates of mean temperatures.
If you want to compute the difference between the current month and the previous month, you can use the `TimeShift` operator.
You will have two processing graphs.
One is the unmodified temperature raster source.
The other is the same source, shifted by one month.
Then, you can use both processing graphs as sources of an [`Expression`](/docs/operators/expression) operator.

_Note_: This operator modifies the time values of the returned data.
For rasters and vector data, it shifts the time intervals opposite to the time shift specified in the operator.
This is necessary to have only data inside the result that is part of the [`QueryRectangle`'s](/docs/datatypes/queryrectangle) time interval.
As an example, we shift monthly data by one month to the past.
Our query rectangle points to February.
Then, the operator shifts the query rectangle to January.
The data, originally valid for January, is shifted forward to February again, to fit into the original query rectangle, which is February.

Shifts by months or years keep the day and the time of day.
Since months differ in length, some days have no counterpart in the other month:

- If the result has more days than the source, the last day of the source is shown until the end of the month.
  For instance, daily data shifted by one month to the past shows February 28 from March 28 to March 31, as one time step.
- If the result has fewer days than the source, the additional days of the source are left out.
  For instance, January 29 to 31 do not appear in a February with 28 days, which shows January 28 on its last day.

The same holds for February 29 in shifts by years.

## Parameters

| Name         | Type            | Description                                   | Examples     |
| ------------ | --------------- | --------------------------------------------- | ------------ |
| type         | string          |                                               | `"absolute"` |
| granularity  | TimeGranularity | Time granularity for the relative shift.      | `"months"`   |
| value        | integer         | Signed time step for the relative shift.      | `-1`<br>`1`  |
| type         | string          |                                               | `"absolute"` |
| timeInterval | TimeInterval    | Fixed time interval used as the shift target. |              |

## Sources

| Name   | Type                         | Description                                                         |
| ------ | ---------------------------- | ------------------------------------------------------------------- |
| source | SingleRasterOrVectorOperator | It is either a single `RasterOperator` or a single `VectorOperator` |

## Examples

```json
{
    "type": "TimeShift",
    "params": {
        "type": "relative",
        "granularity": "months",
        "value": -1
    },
    "sources": {
        "source": {
            "type": "GdalSource",
            "params": {
                "data": "ndvi"
            }
        }
    }
}
```

```json
{
    "type": "TimeShift",
    "params": {
        "type": "absolute",
        "time_interval": {
            "start": "2010-01-01T00:00:00Z",
            "end": "2010-02-01T00:00:00Z"
        }
    },
    "sources": {
        "source": {
            "type": "GdalSource",
            "params": {
                "data": "ndvi"
            }
        }
    }
}
```
