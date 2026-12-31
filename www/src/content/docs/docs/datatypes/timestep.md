---
title: Time Step
---

A time step consists of granularity and the number of steps.
For instance, you can specify yearly steps by settings the granularity to `Years` and the number of steps to 1.
Half-yearly steps can be specified by setting the granularity to `Months` and the number of steps to 6.

| Parameter     | Type              | Description                   | Example Value |
| ------------- | ----------------- | ----------------------------- | ------------- |
| `granularity` | `TimeGranularity` | granularity of the time steps | `months`      |
| `step`        | `integer`         | number of time steps          | 1             |

## TimeGranularity

The granularity of the time steps can take one of the following values.

| Variant   | Description  |
| --------- | ------------ |
| `millis`  | milliseconds |
| `seconds` | seconds      |
| `minutes` | minutes      |
| `hours`   | hours        |
| `days`    | days         |
| `months`  | months       |
| `years`   | years        |

`millis` to `days` have a fixed length, so all steps are equally long.
`months` and `years` follow the calendar, so the length of the steps differs.
For example, a step of one month has 28 to 31 days, and a step of 30 days always has 30 days.

## Series of time steps

Time steps are always counted from a reference time.
Some months do not have the day of the reference.
The step then starts on the last day of this month.
The later steps return to the original day.

| Reference  | Next monthly steps in 2024              |
| ---------- | --------------------------------------- |
| 1 January  | 1 February, 1 March, 1 April, 1 May     |
| 31 January | 29 February, 31 March, 30 April, 31 May |
| 30 April   | 30 May, 30 June, 30 July, 30 August     |

For calendar months, use a reference on the first day of a month.

# Example JSON

```json
{
    "granularity": "months",
    "step": 1
}
```
