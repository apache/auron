// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, BooleanArray, Date32Array, Date32Builder, Decimal128Array, Float64Array,
        Int32Array, StringArray, StringBuilder, TimestampMicrosecondBuilder,
        TimestampMillisecondArray, as_primitive_array,
    },
    compute::{DatePart, binary, date_part, try_binary},
    datatypes::{DataType, Date32Type, Int32Type, TimeUnit},
    error::ArrowError,
};
use chrono::{Duration, LocalResult, Months, NaiveDate, Offset, TimeZone, Utc, prelude::*};
use chrono_tz::Tz;
use datafusion::{
    common::{DataFusionError, Result, ScalarValue},
    physical_plan::ColumnarValue,
};
use datafusion_ext_commons::arrow::cast::cast;

/// Formats seconds in a fixed-offset timezone. NativeConverters guards local
/// years 0001..9999 and evaluates other values with Spark's original expression.
pub fn spark_from_unixtime(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let [seconds, format, offset] = args else {
        return Err(DataFusionError::Execution(
            "Spark_FromUnixTime requires [seconds, format, offset]".into(),
        ));
    };
    let format = match format {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(format)))
            if matches!(format.as_str(), "%Y-%m-%d %H:%M:%S" | "%Y-%m-%d" | "%Y%m%d") =>
        {
            format.as_str()
        }
        _ => {
            return Err(DataFusionError::Execution(
                "Spark_FromUnixTime requires a supported constant format".into(),
            ));
        }
    };
    let offset = match offset {
        ColumnarValue::Scalar(ScalarValue::Int32(Some(offset)))
            if (-64800..=64800).contains(offset) =>
        {
            i64::from(*offset)
        }
        _ => {
            return Err(DataFusionError::Execution(
                "Spark_FromUnixTime requires a constant offset within 18 hours".into(),
            ));
        }
    };
    let format_seconds = |seconds: i64| -> Result<String> {
        let local_seconds = seconds
            .checked_add(offset)
            .filter(|seconds| (-62135596800..253402300800).contains(seconds))
            .ok_or_else(|| {
                DataFusionError::Execution("Spark_FromUnixTime outside native date range".into())
            })?;
        let local = Utc
            .timestamp_opt(local_seconds, 0)
            .single()
            .ok_or_else(|| {
                DataFusionError::Execution("Spark_FromUnixTime invalid timestamp".into())
            })?;
        Ok(local.format(format).to_string())
    };
    match seconds {
        ColumnarValue::Scalar(ScalarValue::Int64(seconds)) => Ok(ColumnarValue::Scalar(
            ScalarValue::Utf8(seconds.map(format_seconds).transpose()?),
        )),
        ColumnarValue::Array(array) => {
            let seconds = datafusion::common::cast::as_int64_array(array)?;
            let mut result = StringBuilder::with_capacity(seconds.len(), seconds.len() * 19);
            for seconds in seconds {
                match seconds {
                    Some(seconds) => result.append_value(format_seconds(seconds)?),
                    None => result.append_null(),
                }
            }
            Ok(ColumnarValue::Array(Arc::new(result.finish())))
        }
        _ => Err(DataFusionError::Execution(
            "Spark_FromUnixTime requires Int64 seconds".into(),
        )),
    }
}

/// Spark `weekofyear()`: ISO week number (Monday-based, week 1 has >3 days).
/// For timestamps, localizes to the given timezone before computing the week.
/// Defaults to UTC when no timezone is provided.
pub fn spark_weekofyear(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let array = args[0].clone().into_array(1)?;

    let default_tz = chrono_tz::UTC;
    let tz: Tz = if args.len() > 1 {
        match &args[1] {
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)))
            | ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(s))) => {
                s.parse::<Tz>().map_err(|_| {
                    DataFusionError::Execution(format!("spark_weekofyear invalid timezone: {s}"))
                })?
            }
            _ => default_tz,
        }
    } else {
        default_tz
    };

    match array.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let ts_arr = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("internal cast to TimestampMillisecondArray must succeed");

            let weekofyear = Int32Array::from_iter(ts_arr.iter().map(|opt_ms| {
                opt_ms.and_then(|ms| {
                    tz.timestamp_millis_opt(ms)
                        .single()
                        .map(|dt| dt.date_naive().iso_week().week() as i32)
                })
            }));

            Ok(ColumnarValue::Array(Arc::new(weekofyear)))
        }
        _ => {
            let input = cast(&array, &DataType::Date32)?;
            let input = input
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("internal cast to Date32 must succeed");

            let epoch =
                NaiveDate::from_ymd_opt(1970, 1, 1).expect("1970-01-01 must be a valid date");
            let weekofyear = Int32Array::from_iter(input.iter().map(|opt_days| {
                opt_days.and_then(|days| {
                    epoch
                        .checked_add_signed(Duration::days(days as i64))
                        .map(|date| date.iso_week().week() as i32)
                })
            }));

            Ok(ColumnarValue::Array(Arc::new(weekofyear)))
        }
    }
}

fn parse_tz(args: &[ColumnarValue]) -> Option<Tz> {
    parse_tz_value(args.get(1))
}

fn parse_tz_value(arg: Option<&ColumnarValue>) -> Option<Tz> {
    match arg {
        Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)))) => s.parse::<Tz>().ok(),
        _ => None,
    }
}

fn local_datetime(epoch_ms: i64, tz_opt: Option<Tz>) -> Option<NaiveDateTime> {
    let dt_utc = Utc.timestamp_millis_opt(epoch_ms).single()?;
    Some(match tz_opt {
        Some(tz) => dt_utc.with_timezone(&tz).naive_local(),
        None => dt_utc.naive_utc(),
    })
}

fn start_of_local_day_ms(local_date: NaiveDate, tz_opt: Option<Tz>) -> Option<i64> {
    let local_midnight = local_date.and_hms_opt(0, 0, 0)?;

    match tz_opt {
        Some(tz) => match tz.from_local_datetime(&local_midnight) {
            LocalResult::Single(dt) => Some(dt.with_timezone(&Utc).timestamp_millis()),
            LocalResult::Ambiguous(dt1, dt2) => {
                Some(dt1.min(dt2).with_timezone(&Utc).timestamp_millis())
            }
            LocalResult::None => {
                for minute in 1..=(24 * 60) {
                    let candidate = local_midnight + chrono::Duration::minutes(minute);
                    match tz.from_local_datetime(&candidate) {
                        LocalResult::Single(dt) => {
                            return Some(dt.with_timezone(&Utc).timestamp_millis());
                        }
                        LocalResult::Ambiguous(dt1, dt2) => {
                            return Some(dt1.min(dt2).with_timezone(&Utc).timestamp_millis());
                        }
                        LocalResult::None => continue,
                    }
                }
                None
            }
        },
        None => Some(local_midnight.and_utc().timestamp_millis()),
    }
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap_year = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
            if leap_year { 29 } else { 28 }
        }
        _ => unreachable!("month must be in 1..=12"),
    }
}

fn round_to_8_digits(value: f64) -> f64 {
    const SCALE: f64 = 1.0e8;
    ((value * SCALE) + 0.5).floor() / SCALE
}

fn months_between_value(
    timestamp1_ms: i64,
    timestamp2_ms: i64,
    round_off: bool,
    tz_opt: Option<Tz>,
) -> Option<f64> {
    const SECONDS_PER_DAY: i64 = 86_400;
    const SECONDS_PER_MONTH: i64 = 31 * SECONDS_PER_DAY;

    let local_dt1 = local_datetime(timestamp1_ms, tz_opt)?;
    let local_dt2 = local_datetime(timestamp2_ms, tz_opt)?;
    let date1 = local_dt1.date();
    let date2 = local_dt2.date();

    let months1 = date1.year() * 12 + date1.month() as i32;
    let months2 = date2.year() * 12 + date2.month() as i32;
    let month_diff = (months1 - months2) as f64;

    let day1 = date1.day();
    let day2 = date2.day();
    let days_to_month_end1 = days_in_month(date1.year(), date1.month()) - day1;
    let days_to_month_end2 = days_in_month(date2.year(), date2.month()) - day2;

    if day1 == day2 || (days_to_month_end1 == 0 && days_to_month_end2 == 0) {
        return Some(month_diff);
    }

    let start_of_day1_ms = start_of_local_day_ms(date1, tz_opt)?;
    let start_of_day2_ms = start_of_local_day_ms(date2, tz_opt)?;
    let seconds_in_day1 = (timestamp1_ms - start_of_day1_ms) / 1000;
    let seconds_in_day2 = (timestamp2_ms - start_of_day2_ms) / 1000;
    let seconds_diff =
        (day1 as i64 - day2 as i64) * SECONDS_PER_DAY + seconds_in_day1 - seconds_in_day2;

    let result = month_diff + seconds_diff as f64 / SECONDS_PER_MONTH as f64;
    Some(if round_off {
        round_to_8_digits(result)
    } else {
        result
    })
}

/// DST-aware UTC offset in seconds for a given instant and timezone.
fn offset_seconds_at(tz: Tz, epoch_ms: i64) -> i32 {
    let dt_utc = Utc.timestamp_millis_opt(epoch_ms).single();
    match dt_utc {
        Some(dt) => tz
            .offset_from_utc_datetime(&dt.naive_utc())
            .fix()
            .local_minus_utc(),
        None => 0,
    }
}

/// Convert timestamp millis to local-timezone Date32 (days since epoch).
fn ts_ms_to_local_date32(ts: &TimestampMillisecondArray, tz: Tz) -> Date32Array {
    const MS_PER_SEC: i64 = 1000;
    const MS_PER_DAY: i64 = 86_400_000;

    Date32Array::from_iter(ts.iter().map(|opt_ms| {
        opt_ms.map(|epoch_ms| {
            let local_ms = epoch_ms + offset_seconds_at(tz, epoch_ms) as i64 * MS_PER_SEC;
            let local_days = if local_ms >= 0 {
                local_ms / MS_PER_DAY
            } else {
                (local_ms - MS_PER_DAY + 1) / MS_PER_DAY
            };
            local_days as i32
        })
    }))
}

/// Resolve input to a Date32Array, applying timezone adjustment for timestamps.
fn resolve_local_date32(args: &[ColumnarValue]) -> Result<Date32Array> {
    match parse_tz(args) {
        Some(tz) => {
            let arr = cast(
                &args[0].clone().into_array(1)?,
                &DataType::Timestamp(TimeUnit::Millisecond, None),
            )?;
            let ts = arr
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("cast to Timestamp(Millisecond, None) must succeed");
            Ok(ts_ms_to_local_date32(ts, tz))
        }
        None => {
            let arr = cast(&args[0].clone().into_array(1)?, &DataType::Date32)?;
            Ok(arr
                .as_any()
                .downcast_ref::<Date32Array>()
                .expect("cast to Date32 must succeed")
                .clone())
        }
    }
}

pub fn spark_year(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let local = resolve_local_date32(args)?;
    Ok(ColumnarValue::Array(date_part(
        &(Arc::new(local) as ArrayRef),
        DatePart::Year,
    )?))
}

pub fn spark_month(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let local = resolve_local_date32(args)?;
    Ok(ColumnarValue::Array(date_part(
        &(Arc::new(local) as ArrayRef),
        DatePart::Month,
    )?))
}

pub fn spark_day(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let local = resolve_local_date32(args)?;
    Ok(ColumnarValue::Array(date_part(
        &(Arc::new(local) as ArrayRef),
        DatePart::Day,
    )?))
}

pub fn spark_dayofyear(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let local = resolve_local_date32(args)?;
    Ok(ColumnarValue::Array(date_part(
        &(Arc::new(local) as ArrayRef),
        DatePart::DayOfYear,
    )?))
}

pub fn spark_last_day(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let input = resolve_local_date32(args)?;
    let last_day = Date32Array::from_iter(input.iter().map(|opt_days| {
        opt_days
            .and_then(NaiveDate::from_epoch_days)
            .and_then(|date| date.with_day(days_in_month(date.year(), date.month())))
            .map(|date| date.to_epoch_days())
    }));

    Ok(ColumnarValue::Array(Arc::new(last_day)))
}

pub fn spark_trunc(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(
            "trunc requires two arguments".to_string(),
        ));
    }
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let dates = cast(&arrays[0], &DataType::Date32)?;
    let formats = cast(&arrays[1], &DataType::Utf8)?;
    let dates = as_primitive_array::<Date32Type>(&dates);
    let formats = formats
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("cast to Utf8 must succeed");
    let result = dates
        .iter()
        .zip(formats.iter())
        .map(|(days, format)| {
            let (Some(days), Some(format)) = (days, format) else {
                return Ok(None);
            };
            // Gregorian dates repeat every 400 years; keep Chrono within its range.
            let date = NaiveDate::from_epoch_days(days.rem_euclid(146097))
                .expect("date within a Gregorian cycle must be valid");
            let format = format.to_uppercase();
            let truncated = match format.as_str() {
                "YEAR" | "YYYY" | "YY" => date.with_ordinal(1),
                "QUARTER" => date
                    .with_day(1)
                    .and_then(|date| date.with_month(date.month0() / 3 * 3 + 1)),
                "MONTH" | "MM" | "MON" => date.with_day(1),
                "WEEK" => {
                    // Match Spark's getNextDateForDayOfWeek(days - 7, MONDAY),
                    // including wrapping Int arithmetic at Date32 boundaries.
                    let start = days.wrapping_sub(7);
                    return Ok(Some(
                        start
                            .wrapping_add(1)
                            .wrapping_add(3_i32.wrapping_sub(start).rem_euclid(7)),
                    ));
                }
                _ => return Ok(None),
            }
            .expect("truncating within a Gregorian cycle must produce a valid date");
            let offset = truncated.to_epoch_days() - date.to_epoch_days();
            let truncated = if format == "QUARTER" {
                // Spark checks the quarter's epoch day, independently of ANSI mode.
                days.checked_add(offset)
                    .ok_or_else(|| DataFusionError::Execution("trunc date overflow".to_string()))?
            } else {
                days.wrapping_add(offset)
            };
            Ok(Some(truncated))
        })
        .collect::<Result<Date32Array>>()?;
    if args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

pub fn spark_next_day(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 3 {
        return Err(DataFusionError::Execution(
            "next_day requires three arguments".to_string(),
        ));
    }
    let fail_on_error = match &args[2] {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(value))) => *value,
        _ => {
            return Err(DataFusionError::Execution(
                "next_day failOnError must be a boolean scalar".to_string(),
            ));
        }
    };
    let scalar_result = args[..2]
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
    let arrays = ColumnarValue::values_to_arrays(&args[..2])?;
    let dates = cast(&arrays[0], &DataType::Date32)?;
    let weekdays = cast(&arrays[1], &DataType::Utf8)?;
    let dates = as_primitive_array::<Date32Type>(&dates);
    let weekdays = weekdays
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("cast to Utf8 must succeed");
    let mut result = Date32Builder::with_capacity(dates.len());

    for (date, weekday) in dates.iter().zip(weekdays.iter()) {
        match (date, weekday) {
            (Some(date), Some(weekday)) => {
                // Spark numbers weekdays from Thursday (1970-01-01) = 0.
                let day_of_week: i32 = match weekday.to_uppercase().as_str() {
                    "SU" | "SUN" | "SUNDAY" => 3,
                    "MO" | "MON" | "MONDAY" => 4,
                    "TU" | "TUE" | "TUESDAY" => 5,
                    "WE" | "WED" | "WEDNESDAY" => 6,
                    "TH" | "THU" | "THURSDAY" => 0,
                    "FR" | "FRI" | "FRIDAY" => 1,
                    "SA" | "SAT" | "SATURDAY" => 2,
                    _ if fail_on_error => {
                        return Err(DataFusionError::Execution(format!(
                            "Illegal input for day of week: {weekday}"
                        )));
                    }
                    _ => {
                        result.append_null();
                        continue;
                    }
                };
                let offset = (day_of_week - 1).wrapping_sub(date).rem_euclid(7);
                result.append_value(date.wrapping_add(1).wrapping_add(offset));
            }
            _ => result.append_null(),
        }
    }

    let result: ArrayRef = Arc::new(result.finish());
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

pub fn spark_datediff(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let dates = ColumnarValue::values_to_arrays(args)?;
    let end_date = cast(&dates[0], &DataType::Date32)?;
    let start_date = cast(&dates[1], &DataType::Date32)?;
    let end_date = end_date
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("cast to Date32 must succeed");
    let start_date = start_date
        .as_any()
        .downcast_ref::<Date32Array>()
        .expect("cast to Date32 must succeed");
    let result = Int32Array::from_iter(end_date.iter().zip(start_date.iter()).map(
        |(end_date, start_date)| {
            end_date
                .zip(start_date)
                .map(|(end_date, start_date)| end_date.wrapping_sub(start_date))
        },
    ));

    Ok(ColumnarValue::Array(Arc::new(result)))
}

pub fn spark_date_add(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    spark_date_add_sub(args, i32::wrapping_add)
}

pub fn spark_date_sub(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    spark_date_add_sub(args, i32::wrapping_sub)
}

fn spark_date_add_sub(
    args: &[ColumnarValue],
    op: impl Fn(i32, i32) -> i32,
) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return Err(DataFusionError::Execution(
            "date_add/date_sub requires two arguments".to_string(),
        ));
    }
    let arrays = ColumnarValue::values_to_arrays(args)?;
    let dates = cast(&arrays[0], &DataType::Date32)?;
    let days = cast(&arrays[1], &DataType::Int32)?;
    // Spark wraps date arithmetic even in ANSI mode.
    let result: Date32Array = binary(
        as_primitive_array::<Date32Type>(&dates),
        as_primitive_array::<Int32Type>(&days),
        op,
    )?;
    if args
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

pub fn spark_add_months(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 3 {
        return Err(DataFusionError::Execution(
            "add_months requires three arguments".to_string(),
        ));
    }
    let check_overflow = match &args[2] {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(value))) => *value,
        _ => {
            return Err(DataFusionError::Execution(
                "add_months checkOverflow must be a boolean scalar".to_string(),
            ));
        }
    };
    let arrays = ColumnarValue::values_to_arrays(&args[..2])?;
    let dates = cast(&arrays[0], &DataType::Date32)?;
    let months = cast(&arrays[1], &DataType::Int32)?;
    let result: Date32Array = try_binary(
        as_primitive_array::<Date32Type>(&dates),
        as_primitive_array::<Int32Type>(&months),
        |days, months| {
            // Gregorian dates repeat every 400 years (146097 days, 4800 months).
            // Reduce both inputs by whole cycles to cover Date32's full range with Chrono.
            let cycles = i64::from(days.div_euclid(146097)) + i64::from(months.div_euclid(4800));
            let date = NaiveDate::from_epoch_days(days.rem_euclid(146097))
                .expect("date within a Gregorian cycle must be valid")
                .checked_add_months(Months::new(months.rem_euclid(4800) as u32))
                .expect("adding less than 400 years must stay within Chrono's range");
            let result = cycles * 146097 + i64::from(date.to_epoch_days());
            if check_overflow {
                i32::try_from(result)
                    .map_err(|_| ArrowError::ComputeError("add_months date overflow".to_string()))
            } else {
                // Spark 3.0 wraps overflow; Spark 3.1+ throws, independently of ANSI mode.
                Ok(result as i32)
            }
        },
    )?;
    if args[..2]
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
    {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

pub fn spark_make_date(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 4 {
        return Err(DataFusionError::Execution(
            "spark_make_date() requires four arguments".to_string(),
        ));
    }

    let fail_on_error = match &args[3] {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(value))) => *value,
        _ => {
            return Err(DataFusionError::Execution(
                "spark_make_date() failOnError must be a boolean scalar".to_string(),
            ));
        }
    };
    let scalar_result = args[..3]
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
    let arrays = ColumnarValue::values_to_arrays(&args[..3])?;
    let years = arrays[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| {
            DataFusionError::Execution("spark_make_date() year must be Int32".to_string())
        })?;
    let months = arrays[1]
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| {
            DataFusionError::Execution("spark_make_date() month must be Int32".to_string())
        })?;
    let days = arrays[2]
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| {
            DataFusionError::Execution("spark_make_date() day must be Int32".to_string())
        })?;
    let mut result = Date32Builder::with_capacity(years.len());

    for ((year, month), day) in years.iter().zip(months.iter()).zip(days.iter()) {
        match (year, month, day) {
            (Some(year), Some(month), Some(day)) => {
                let date = u32::try_from(month)
                    .ok()
                    .zip(u32::try_from(day).ok())
                    .and_then(|(month, day)| NaiveDate::from_ymd_opt(year, month, day));

                match date {
                    Some(date) => {
                        result.append_value(date.to_epoch_days());
                    }
                    None if !fail_on_error => result.append_null(),
                    None => {
                        return Err(DataFusionError::Execution(format!(
                            "Invalid value for make_date: {year}-{month}-{day}"
                        )));
                    }
                }
            }
            _ => {
                result.append_null();
            }
        }
    }

    let result: ArrayRef = Arc::new(result.finish());
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

pub fn spark_make_timestamp(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 8 {
        return Err(DataFusionError::Execution(
            "spark_make_timestamp() requires eight arguments".to_string(),
        ));
    }
    let fail_on_error = match &args[7] {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(value))) => *value,
        _ => {
            return Err(DataFusionError::Execution(
                "spark_make_timestamp() failOnError must be a boolean scalar".to_string(),
            ));
        }
    };
    let offset = match &args[6] {
        ColumnarValue::Scalar(ScalarValue::Int32(offset))
            if offset.is_none_or(|offset| (-64800..=64800).contains(&offset)) =>
        {
            offset.map(|offset| i64::from(offset) * 1_000_000)
        }
        _ => {
            return Err(DataFusionError::Execution(
                "spark_make_timestamp() timezone must be a fixed offset in seconds".to_string(),
            ));
        }
    };
    let scalar_result = args[..6]
        .iter()
        .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
    let arrays = ColumnarValue::values_to_arrays(&args[..6])?;
    let parts = arrays[..5]
        .iter()
        .map(|array| {
            array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                DataFusionError::Execution(
                    "spark_make_timestamp() date/time fields must be Int32".to_string(),
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let seconds = arrays[5]
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .filter(|array| array.scale() == 6)
        .ok_or_else(|| {
            DataFusionError::Execution(
                "spark_make_timestamp() seconds must be Decimal128 with scale 6".to_string(),
            )
        })?;
    let mut result = TimestampMicrosecondBuilder::with_capacity(seconds.len());
    for i in 0..seconds.len() {
        let Some(offset) = offset.filter(|_| arrays.iter().all(|array| array.is_valid(i))) else {
            result.append_null();
            continue;
        };
        let micros = seconds.value(i);
        let local = if (0..=60_000_000).contains(&micros) {
            u32::try_from(parts[1].value(i))
                .ok()
                .zip(u32::try_from(parts[2].value(i)).ok())
                .and_then(|(month, day)| NaiveDate::from_ymd_opt(parts[0].value(i), month, day))
                .and_then(|date| {
                    date.and_hms_micro_opt(
                        parts[3].value(i) as u32,
                        parts[4].value(i) as u32,
                        (micros / 1_000_000 % 60) as u32,
                        (micros % 1_000_000) as u32,
                    )
                })
                .and_then(|local| {
                    if micros == 60_000_000 {
                        local.checked_add_signed(Duration::minutes(1))
                    } else {
                        Some(local)
                    }
                })
        } else {
            None
        };
        let timestamp = local.map(|local| local.and_utc().timestamp_micros() - offset);
        match timestamp {
            Some(value) => result.append_value(value),
            None if !fail_on_error => result.append_null(),
            None => {
                return Err(DataFusionError::Execution(
                    "Invalid value for make_timestamp".to_string(),
                ));
            }
        }
    }
    let result: ArrayRef = Arc::new(result.finish());
    if scalar_result {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

/// Spark `dayofweek()`: Sunday = 1, Monday = 2, ..., Saturday = 7.
pub fn spark_dayofweek(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let input = resolve_local_date32(args)?;

    // Date32 days since epoch; epoch (1970-01-01) is Thursday (index 4).
    // (days + 4) mod 7 → 0=Sun..6=Sat; Spark wants 1=Sun..7=Sat.
    let dayofweek = Int32Array::from_iter(input.iter().map(|opt_days| {
        opt_days.map(|days| {
            let weekday_index = (days as i64 + 4).rem_euclid(7);
            weekday_index as i32 + 1
        })
    }));

    Ok(ColumnarValue::Array(Arc::new(dayofweek)))
}

pub fn spark_quarter(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let local = resolve_local_date32(args)?;
    let month_arr: ArrayRef = date_part(&(Arc::new(local) as ArrayRef), DatePart::Month)?;
    let month_arr = month_arr
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("date_part(Month) must return Int32Array");
    let quarter =
        Int32Array::from_iter(month_arr.iter().map(|opt_m| opt_m.map(|m| (m - 1) / 3 + 1)));

    Ok(ColumnarValue::Array(Arc::new(quarter)))
}

/// Extract hour/minute/second from a `TimestampMillisecondArray` with optional
/// timezone.
fn extract_hms_with_tz(
    ts: &TimestampMillisecondArray,
    tz_opt: Option<Tz>,
    which: &str,
) -> Int32Array {
    const MS_PER_SEC: i64 = 1000;
    const MS_PER_MIN: i64 = 60 * MS_PER_SEC;
    const MS_PER_HOUR: i64 = 60 * MS_PER_MIN;
    const MS_PER_DAY: i64 = 24 * MS_PER_HOUR;

    Int32Array::from_iter(ts.iter().map(|opt_ms| {
        opt_ms.map(|epoch_ms| {
            let local_ms = if let Some(tz) = tz_opt {
                let off_sec = offset_seconds_at(tz, epoch_ms) as i64;
                epoch_ms + off_sec * MS_PER_SEC
            } else {
                epoch_ms
            };

            let mut day_ms = local_ms % MS_PER_DAY;
            if day_ms < 0 {
                day_ms += MS_PER_DAY;
            }

            match which {
                "hour" => (day_ms / MS_PER_HOUR) as i32,
                "minute" => ((day_ms % MS_PER_HOUR) / MS_PER_MIN) as i32,
                "second" => ((day_ms % MS_PER_MIN) / MS_PER_SEC) as i32,
                _ => unreachable!("which must be one of: hour | minute | second"),
            }
        })
    }))
}

pub fn spark_hour(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let arr_ts_ms_none = cast(
        &args[0].clone().into_array(1)?,
        &DataType::Timestamp(TimeUnit::Millisecond, None),
    )?;

    let ts = arr_ts_ms_none
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("internal cast to Timestamp(Millisecond, None) must succeed");

    let tz = parse_tz(args);
    Ok(ColumnarValue::Array(Arc::new(extract_hms_with_tz(
        ts, tz, "hour",
    ))))
}

pub fn spark_minute(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let arr_ts_ms_none = cast(
        &args[0].clone().into_array(1)?,
        &DataType::Timestamp(TimeUnit::Millisecond, None),
    )?;

    let ts = arr_ts_ms_none
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("internal cast to Timestamp(Millisecond, None) must succeed");

    let tz = parse_tz(args);
    Ok(ColumnarValue::Array(Arc::new(extract_hms_with_tz(
        ts, tz, "minute",
    ))))
}

pub fn spark_second(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let arr_ts_ms_none = cast(
        &args[0].clone().into_array(1)?,
        &DataType::Timestamp(TimeUnit::Millisecond, None),
    )?;

    let ts = arr_ts_ms_none
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("internal cast to Timestamp(Millisecond, None) must succeed");

    let tz = parse_tz(args);
    Ok(ColumnarValue::Array(Arc::new(extract_hms_with_tz(
        ts, tz, "second",
    ))))
}

/// Compute Spark-compatible `months_between(timestamp1, timestamp2, roundOff)`.
///
/// The first two arguments are timestamps in physical UTC milliseconds and the
/// fourth argument is an optional session timezone string used for local date
/// boundary calculations.
pub fn spark_months_between(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 4 {
        return Err(DataFusionError::Execution(
            "spark_months_between() requires four arguments".to_string(),
        ));
    }

    let num_rows = args
        .iter()
        .find_map(|arg| match arg {
            ColumnarValue::Array(arr) => Some(arr.len()),
            ColumnarValue::Scalar(_) => None,
        })
        .unwrap_or(1);

    let timestamp1 = cast(
        &args[0].clone().into_array(num_rows)?,
        &DataType::Timestamp(TimeUnit::Millisecond, None),
    )?;
    let timestamp2 = cast(
        &args[1].clone().into_array(num_rows)?,
        &DataType::Timestamp(TimeUnit::Millisecond, None),
    )?;
    let round_off = cast(&args[2].clone().into_array(num_rows)?, &DataType::Boolean)?;

    let timestamp1 = timestamp1
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("internal cast to Timestamp(Millisecond, None) must succeed");
    let timestamp2 = timestamp2
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .expect("internal cast to Timestamp(Millisecond, None) must succeed");
    let round_off = round_off
        .as_any()
        .downcast_ref::<BooleanArray>()
        .expect("internal cast to Boolean must succeed");
    let tz = parse_tz_value(args.get(3));

    let result = Float64Array::from_iter(
        timestamp1
            .iter()
            .zip(timestamp2.iter())
            .zip(round_off.iter())
            .map(|((timestamp1_ms, timestamp2_ms), round_off)| {
                match (timestamp1_ms, timestamp2_ms, round_off) {
                    (Some(timestamp1_ms), Some(timestamp2_ms), Some(round_off)) => {
                        months_between_value(timestamp1_ms, timestamp2_ms, round_off, tz)
                    }
                    _ => None,
                }
            }),
    );

    Ok(ColumnarValue::Array(Arc::new(result)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, Date32Array, Float64Array, Int32Array, Int64Array, TimestampMillisecondArray,
    };

    use super::*;

    fn make_timestamp_args(parts: [i32; 5], micros: i128, zone: ScalarValue) -> Vec<ColumnarValue> {
        let mut args: Vec<_> = parts
            .into_iter()
            .map(|value| ColumnarValue::Scalar(ScalarValue::Int32(Some(value))))
            .collect();
        args.extend([
            ColumnarValue::Scalar(ScalarValue::Decimal128(Some(micros), 16, 6)),
            ColumnarValue::Scalar(zone),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))),
        ]);
        args
    }

    #[test]
    fn test_make_timestamp_scalar_precision_and_rollover() -> Result<()> {
        for (parts, micros, offset, expected) in [
            (
                [1970, 1, 1, 0, 0],
                123_456,
                0,
                "1970-01-01T00:00:00.123456Z",
            ),
            (
                [1969, 12, 31, 23, 59],
                59_999_999,
                0,
                "1969-12-31T23:59:59.999999Z",
            ),
            ([2019, 6, 30, 23, 59], 60_000_000, 0, "2019-07-01T00:00:00Z"),
            ([2024, 2, 29, 23, 59], 60_000_000, 0, "2024-03-01T00:00:00Z"),
            ([1970, 1, 1, 0, 0], 0, 19_815, "1969-12-31T18:29:45Z"),
            ([1970, 1, 1, 0, 0], 0, -64_800, "1970-01-01T18:00:00Z"),
        ] {
            let args = make_timestamp_args(parts, micros, ScalarValue::Int32(Some(offset)));
            let expected = DateTime::parse_from_rfc3339(expected)
                .expect("valid expected timestamp")
                .timestamp_micros();
            assert!(matches!(
                crate::create_auron_ext_function("Spark_MakeTimestamp", 0)?(&args)?,
                ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(Some(value), None))
                    if value == expected
            ));
        }
        Ok(())
    }

    #[test]
    fn test_make_timestamp_arrays_nulls_and_ansi() -> Result<()> {
        let mut args = make_timestamp_args([1970, 1, 1, 0, 0], 0, ScalarValue::Int32(Some(0)));
        let seconds = Decimal128Array::from(vec![
            Some(999),
            Some(123_456),
            Some(60_000_000),
            Some(60_000_001),
            Some(-1),
            None,
            Some(4_294_967_296),
        ])
        .with_precision_and_scale(16, 6)?;
        args[5] = ColumnarValue::Array(Arc::new(seconds.slice(1, 6)));
        let expected: ArrayRef = Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
            Some(123_456),
            Some(60_000_000),
            None,
            None,
            None,
            None,
        ]));
        assert_eq!(&spark_make_timestamp(&args)?.into_array(6)?, &expected);
        args[7] = ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)));
        assert!(spark_make_timestamp(&args).is_err());

        for field in 0..7 {
            let mut args = make_timestamp_args([2024, 13, 1, 0, 0], 0, ScalarValue::Int32(Some(0)));
            args[7] = ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)));
            args[field] = ColumnarValue::Scalar(match field {
                5 => ScalarValue::Decimal128(None, 16, 6),
                _ => ScalarValue::Int32(None),
            });
            assert!(matches!(
                spark_make_timestamp(&args)?,
                ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(None, None))
            ));
        }
        for parts in [
            [2023, 2, 29, 0, 0],
            [2024, 1, 1, 24, 0],
            [2024, 1, 1, 0, -1],
        ] {
            let mut args = make_timestamp_args(parts, 0, ScalarValue::Int32(Some(0)));
            assert!(matches!(
                spark_make_timestamp(&args)?,
                ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(None, None))
            ));
            args[7] = ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)));
            assert!(spark_make_timestamp(&args).is_err());
        }
        args[5] = ColumnarValue::Array(Arc::new(
            Decimal128Array::from(Vec::<i128>::new()).with_precision_and_scale(16, 6)?,
        ));
        assert_eq!(spark_make_timestamp(&args)?.into_array(0)?.len(), 0);
        Ok(())
    }

    #[test]
    fn test_make_timestamp_validates_arguments() {
        assert!(spark_make_timestamp(&[]).is_err());
        let mut args = make_timestamp_args([2024, 1, 1, 0, 0], 0, ScalarValue::Int32(Some(0)));
        for zone in [
            ScalarValue::Utf8(Some("America/Vancouver".to_string())),
            ScalarValue::Int32(Some(64801)),
        ] {
            args[6] = ColumnarValue::Scalar(zone);
            assert!(spark_make_timestamp(&args).is_err());
        }
        args[6] = ColumnarValue::Scalar(ScalarValue::Int32(Some(0)));
        args[5] = ColumnarValue::Scalar(ScalarValue::Int32(Some(0)));
        assert!(spark_make_timestamp(&args).is_err());
        args[7] = ColumnarValue::Scalar(ScalarValue::Boolean(None));
        assert!(spark_make_timestamp(&args).is_err());
    }

    #[test]
    fn test_spark_from_unixtime_scalars() -> Result<()> {
        for (seconds, format, offset, expected) in [
            (0, "%Y-%m-%d %H:%M:%S", 0, "1970-01-01 00:00:00"),
            (-1, "%Y-%m-%d %H:%M:%S", 0, "1969-12-31 23:59:59"),
            (0, "%Y-%m-%d %H:%M:%S", 28800, "1970-01-01 08:00:00"),
            (0, "%Y-%m-%d %H:%M:%S", -25200, "1969-12-31 17:00:00"),
            (951782400, "%Y-%m-%d", 0, "2000-02-29"),
            (0, "%Y%m%d", 19800, "19700101"),
            (
                -62135596800 - 64800,
                "%Y-%m-%d %H:%M:%S",
                64800,
                "0001-01-01 00:00:00",
            ),
            (
                253402300799 + 64800,
                "%Y-%m-%d %H:%M:%S",
                -64800,
                "9999-12-31 23:59:59",
            ),
        ] {
            let result = spark_from_unixtime(&[
                ColumnarValue::Scalar(ScalarValue::Int64(Some(seconds))),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(format.into()))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(offset))),
            ])?;
            assert!(matches!(
                result,
                ColumnarValue::Scalar(ScalarValue::Utf8(Some(actual))) if actual == expected
            ));
        }
        assert!(matches!(
            spark_from_unixtime(&[
                ColumnarValue::Scalar(ScalarValue::Int64(None)),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("%Y-%m-%d".into()))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(0))),
            ])?,
            ColumnarValue::Scalar(ScalarValue::Utf8(None))
        ));
        Ok(())
    }

    #[test]
    fn test_spark_from_unixtime_sliced_and_empty_arrays() -> Result<()> {
        let values = Int64Array::from(vec![
            Some(i64::MAX),
            None,
            Some(0),
            Some(-1),
            Some(-62135596800 - 28800),
            Some(253402300799 - 28800),
            Some(i64::MIN),
        ]);
        let result = spark_from_unixtime(&[
            ColumnarValue::Array(Arc::new(values.slice(1, 5))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("%Y-%m-%d %H:%M:%S".into()))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(28800))),
        ])?;
        let expected: ArrayRef = Arc::new(StringArray::from(vec![
            None,
            Some("1970-01-01 08:00:00"),
            Some("1970-01-01 07:59:59"),
            Some("0001-01-01 00:00:00"),
            Some("9999-12-31 23:59:59"),
        ]));
        assert_eq!(&result.into_array(5)?, &expected);
        let empty = spark_from_unixtime(&[
            ColumnarValue::Array(Arc::new(values.slice(0, 0))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("%Y%m%d".into()))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(0))),
        ])?;
        assert_eq!(empty.into_array(0)?.len(), 0);
        Ok(())
    }

    #[test]
    fn test_spark_from_unixtime_rejects_unguarded_values_and_invalid_arguments() {
        let args = [
            ColumnarValue::Scalar(ScalarValue::Int64(Some(0))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("%Y-%m-%d".into()))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(0))),
        ];
        assert!(spark_from_unixtime(&args[..2]).is_err());
        for (index, value) in [
            (0, ColumnarValue::Scalar(ScalarValue::Int64(Some(i64::MIN)))),
            (0, ColumnarValue::Scalar(ScalarValue::Int64(Some(i64::MAX)))),
            (
                0,
                ColumnarValue::Scalar(ScalarValue::Int64(Some(-62135596801))),
            ),
            (
                0,
                ColumnarValue::Scalar(ScalarValue::Int64(Some(253402300800))),
            ),
            (0, ColumnarValue::Scalar(ScalarValue::Int32(Some(0)))),
            (0, ColumnarValue::Array(Arc::new(Int32Array::from(vec![0])))),
            (
                1,
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("%Q".into()))),
            ),
            (1, ColumnarValue::Scalar(ScalarValue::Utf8(None))),
            (
                1,
                ColumnarValue::Array(Arc::new(StringArray::from(vec!["%Y-%m-%d"]))),
            ),
            (2, ColumnarValue::Scalar(ScalarValue::Int32(Some(64801)))),
            (2, ColumnarValue::Scalar(ScalarValue::Int32(None))),
        ] {
            let mut invalid = args.clone();
            invalid[index] = value;
            assert!(spark_from_unixtime(&invalid).is_err());
        }
    }

    #[test]
    fn test_spark_year() -> Result<()> {
        let input = Arc::new(Date32Array::from(vec![
            Some(0),
            Some(1000),
            Some(2000),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1970),
            Some(1972),
            Some(1975),
            None,
        ]));
        assert_eq!(&spark_year(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_month() -> Result<()> {
        let input = Arc::new(Date32Array::from(vec![Some(0), Some(35), Some(65), None]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef =
            Arc::new(Int32Array::from(vec![Some(1), Some(2), Some(3), None]));
        assert_eq!(&spark_month(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_day() -> Result<()> {
        let input = Arc::new(Date32Array::from(vec![
            Some(0),
            Some(10),
            Some(20),
            Some(30),
            Some(40),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(11),
            Some(21),
            Some(31),
            Some(10),
            None,
        ]));
        assert_eq!(&spark_day(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_dayofyear() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let input = Arc::new(Date32Array::from(vec![
            Some(date(2016, 4, 9)),
            Some(date(2023, 12, 31)),
            Some(date(2024, 12, 31)),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(100),
            Some(365),
            Some(366),
            None,
        ]));
        assert_eq!(&spark_dayofyear(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_last_day() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let input = Arc::new(Date32Array::from(vec![
            Some(date(2009, 1, 12)),
            Some(date(2024, 2, 10)),
            Some(date(2023, 2, 10)),
            Some(date(1969, 12, 1)),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(date(2009, 1, 31)),
            Some(date(2024, 2, 29)),
            Some(date(2023, 2, 28)),
            Some(date(1969, 12, 31)),
            None,
        ]));
        assert_eq!(&spark_last_day(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_trunc() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let august = date(2019, 8, 4);
        let cases = [
            (Some(august), Some("YEAR"), Some(date(2019, 1, 1))),
            (Some(august), Some("yyyy"), Some(date(2019, 1, 1))),
            (Some(august), Some("yY"), Some(date(2019, 1, 1))),
            (Some(august), Some("quarter"), Some(date(2019, 7, 1))),
            (Some(august), Some("MONTH"), Some(date(2019, 8, 1))),
            (Some(august), Some("mm"), Some(date(2019, 8, 1))),
            (Some(august), Some("MoN"), Some(date(2019, 8, 1))),
            (Some(august), Some("week"), Some(date(2019, 7, 29))),
            (Some(date(2024, 1, 1)), Some("WEEK"), Some(date(2024, 1, 1))),
            (
                Some(date(2023, 1, 1)),
                Some("WEEK"),
                Some(date(2022, 12, 26)),
            ),
            (Some(date(2024, 2, 29)), Some("MM"), Some(date(2024, 2, 1))),
            (
                Some(date(2000, 5, 31)),
                Some("QUARTER"),
                Some(date(2000, 4, 1)),
            ),
            (
                Some(date(1969, 12, 31)),
                Some("quarter"),
                Some(date(1969, 10, 1)),
            ),
            (Some(date(-1, 2, 28)), Some("YEAR"), Some(date(-1, 1, 1))),
            (Some(august), Some("DAY"), None),
            (Some(august), Some("DD"), None),
            (Some(august), Some("HOUR"), None),
            (Some(august), Some("INVALID"), None),
            (Some(august), Some(" MONTH "), None),
            (Some(august), Some(""), None),
            (None, Some("YEAR"), None),
            (Some(august), None, None),
        ];
        let dates: ArrayRef = Arc::new(Date32Array::from_iter(cases.iter().map(|c| c.0)));
        let formats: ArrayRef = Arc::new(StringArray::from_iter(cases.iter().map(|c| c.1)));
        let expected: ArrayRef = Arc::new(Date32Array::from_iter(cases.iter().map(|c| c.2)));
        let function = crate::create_auron_ext_function("Spark_Trunc", 0)?;
        for (offset, len) in [(0, cases.len()), (1, cases.len() - 2), (0, 0)] {
            let result = function(&[
                ColumnarValue::Array(dates.slice(offset, len)),
                ColumnarValue::Array(formats.slice(offset, len)),
            ])?;
            assert_eq!(&result.into_array(len)?, &expected.slice(offset, len));
        }
        assert!(spark_trunc(&[]).is_err());
        for days in [i32::MIN, i32::MIN + 1] {
            assert!(
                function(&[
                    ColumnarValue::Scalar(ScalarValue::Date32(Some(days))),
                    ColumnarValue::Scalar(ScalarValue::Utf8(Some("quarter".to_string()))),
                ])
                .expect_err("quarter truncation below Date32's minimum must fail")
                .to_string()
                .contains("overflow")
            );
        }
        Ok(())
    }

    #[test]
    fn test_spark_trunc_scalar_arguments() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(date(2024, 2, 29)),
            Some(date(1969, 12, 31)),
            None,
        ]));
        let formats: ArrayRef = Arc::new(StringArray::from(vec![Some("MM"), Some("WEEK"), None]));
        let scalar_date = ColumnarValue::Scalar(ScalarValue::Date32(Some(date(2024, 2, 29))));
        for (dates, formats, expected) in [
            (
                scalar_date.clone(),
                ColumnarValue::Array(formats.clone()),
                vec![Some(date(2024, 2, 1)), Some(date(2024, 2, 26)), None],
            ),
            (
                ColumnarValue::Array(dates),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("WEEK".to_string()))),
                vec![Some(date(2024, 2, 26)), Some(date(1969, 12, 29)), None],
            ),
        ] {
            let expected: ArrayRef = Arc::new(Date32Array::from(expected));
            assert_eq!(&spark_trunc(&[dates, formats])?.into_array(3)?, &expected);
        }
        for (days, format, expected) in [
            (Some(date(2024, 2, 29)), Some("MM"), Some(date(2024, 2, 1))),
            (None, Some("YEAR"), None),
            (Some(0), None, None),
            (Some(0), Some("DAY"), None),
        ] {
            let result = spark_trunc(&[
                ColumnarValue::Scalar(ScalarValue::Date32(days)),
                ColumnarValue::Scalar(ScalarValue::Utf8(format.map(str::to_string))),
            ])?;
            assert!(
                matches!(result, ColumnarValue::Scalar(ScalarValue::Date32(value)) if value == expected)
            );
        }
        Ok(())
    }

    #[test]
    fn test_spark_next_day() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let monday = date(2024, 1, 1);
        let dates = Arc::new(Date32Array::from(vec![
            Some(monday),
            Some(monday),
            Some(monday),
            Some(monday),
            Some(monday),
            Some(monday),
            Some(monday),
            Some(date(2024, 12, 31)),
            Some(date(1969, 12, 31)),
            Some(monday),
            None,
            Some(monday),
        ]));
        let weekdays = Arc::new(StringArray::from(vec![
            Some("MON"),
            Some("tuE"),
            Some("WEDNESDAY"),
            Some("TH"),
            Some("FRI"),
            Some("SAT"),
            Some("SUNDAY"),
            Some("THURSDAY"),
            Some("TH"),
            Some(" MON "),
            Some("MO"),
            None,
        ]));
        let expected: ArrayRef = Arc::new(Date32Array::from(vec![
            Some(date(2024, 1, 8)),
            Some(date(2024, 1, 2)),
            Some(date(2024, 1, 3)),
            Some(date(2024, 1, 4)),
            Some(date(2024, 1, 5)),
            Some(date(2024, 1, 6)),
            Some(date(2024, 1, 7)),
            Some(date(2025, 1, 2)),
            Some(date(1970, 1, 1)),
            None,
            None,
            None,
        ]));
        let function = crate::create_auron_ext_function("Spark_NextDay", 0)?;
        let result = function(&[
            ColumnarValue::Array(dates),
            ColumnarValue::Array(weekdays),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))),
        ])?;
        assert_eq!(&result.into_array(12)?, &expected);

        let args = [
            ColumnarValue::Scalar(ScalarValue::Date32(Some(monday))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("MO".to_string()))),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
        ];
        assert!(matches!(
            function(&args)?,
            ColumnarValue::Scalar(ScalarValue::Date32(Some(value))) if value == date(2024, 1, 8)
        ));
        let invalid = [
            args[0].clone(),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some(" MON ".to_string()))),
            args[2].clone(),
        ];
        assert!(
            function(&invalid)
                .expect_err("invalid weekday must fail")
                .to_string()
                .contains("Illegal input for day of week")
        );
        Ok(())
    }

    #[test]
    fn test_spark_datediff() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let end_date = Arc::new(Date32Array::from(vec![
            Some(date(2009, 7, 31)),
            Some(date(2009, 7, 30)),
            Some(date(2024, 1, 1)),
            Some(date(2024, 3, 1)),
            Some(date(2025, 1, 1)),
            None,
            Some(date(2024, 1, 1)),
        ]));
        let start_date = Arc::new(Date32Array::from(vec![
            Some(date(2009, 7, 30)),
            Some(date(2009, 7, 31)),
            Some(date(2024, 1, 1)),
            Some(date(2024, 2, 28)),
            Some(date(2024, 12, 31)),
            Some(date(2024, 1, 1)),
            None,
        ]));
        let args = vec![
            ColumnarValue::Array(end_date),
            ColumnarValue::Array(start_date),
        ];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(-1),
            Some(0),
            Some(2),
            Some(1),
            None,
            None,
        ]));
        assert_eq!(&spark_datediff(&args)?.into_array(7)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_date_add_sub() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        // start date, offset, expected date_add, expected date_sub
        let cases = [
            (date(2024, 2, 28), 1, date(2024, 2, 29), date(2024, 2, 27)),
            (date(2024, 3, 1), -1, date(2024, 2, 29), date(2024, 3, 2)),
            (date(2023, 3, 1), 1, date(2023, 3, 2), date(2023, 2, 28)),
            (date(2024, 1, 31), 1, date(2024, 2, 1), date(2024, 1, 30)),
            (date(2024, 12, 31), 1, date(2025, 1, 1), date(2024, 12, 30)),
            (date(1969, 12, 31), 1, 0, date(1969, 12, 30)),
            (0, 0, 0, 0),
            (i32::MAX, 1, i32::MIN, i32::MAX - 1),
            (i32::MIN, 1, i32::MIN + 1, i32::MAX),
            (0, i32::MIN, i32::MIN, i32::MIN),
            (-1, i32::MIN, i32::MAX, i32::MAX),
        ];
        let dates = Date32Array::from_iter(cases.iter().map(|c| Some(c.0)).chain([None, Some(0)]));
        let days = Int32Array::from_iter(cases.iter().map(|c| Some(c.1)).chain([Some(1), None]));
        let args = [
            ColumnarValue::Array(Arc::new(dates)),
            ColumnarValue::Array(Arc::new(days)),
        ];
        for (name, expected) in [
            (
                "Spark_DateAdd",
                cases.iter().map(|c| Some(c.2)).collect::<Vec<_>>(),
            ),
            (
                "Spark_DateSub",
                cases.iter().map(|c| Some(c.3)).collect::<Vec<_>>(),
            ),
        ] {
            let function = crate::create_auron_ext_function(name, 0)?;
            let expected: ArrayRef = Arc::new(Date32Array::from_iter(
                expected.into_iter().chain([None, None]),
            ));
            assert_eq!(&function(&args)?.into_array(expected.len())?, &expected);
        }
        Ok(())
    }

    #[test]
    fn test_spark_date_add_sub_shapes_and_day_types() -> Result<()> {
        for (name, direction) in [("Spark_DateAdd", 1), ("Spark_DateSub", -1)] {
            let function = crate::create_auron_ext_function(name, 0)?;
            for day_type in [DataType::Int8, DataType::Int16, DataType::Int32] {
                let days = cast(&Int32Array::from(vec![Some(1), Some(-1), None]), &day_type)?;
                let day = ScalarValue::try_from_array(&days, 0)?;
                let null_day = ScalarValue::try_from_array(&days, 2)?;
                let dates: ArrayRef = Arc::new(Date32Array::from(vec![Some(0), Some(0), None]));
                for (start, offset, expected) in [
                    (
                        ColumnarValue::Array(dates.clone()),
                        ColumnarValue::Array(days.clone()),
                        vec![Some(direction), Some(-direction), None],
                    ),
                    (
                        ColumnarValue::Scalar(ScalarValue::Date32(Some(0))),
                        ColumnarValue::Array(days),
                        vec![Some(direction), Some(-direction), None],
                    ),
                    (
                        ColumnarValue::Array(dates.clone()),
                        ColumnarValue::Scalar(day.clone()),
                        vec![Some(direction), Some(direction), None],
                    ),
                    (
                        ColumnarValue::Array(dates),
                        ColumnarValue::Scalar(null_day),
                        vec![None, None, None],
                    ),
                ] {
                    let expected: ArrayRef = Arc::new(Date32Array::from(expected));
                    assert_eq!(&function(&[start, offset])?.into_array(3)?, &expected);
                }
                let result = function(&[
                    ColumnarValue::Scalar(ScalarValue::Date32(Some(0))),
                    ColumnarValue::Scalar(day.clone()),
                ])?;
                assert!(
                    matches!(result, ColumnarValue::Scalar(ScalarValue::Date32(Some(v))) if v == direction)
                );
                let result = function(&[
                    ColumnarValue::Scalar(ScalarValue::Date32(None)),
                    ColumnarValue::Scalar(day.clone()),
                ])?;
                assert!(matches!(
                    result,
                    ColumnarValue::Scalar(ScalarValue::Date32(None))
                ));
                let empty = function(&[
                    ColumnarValue::Array(Arc::new(Date32Array::from(Vec::<i32>::new()))),
                    ColumnarValue::Scalar(day),
                ])?
                .into_array(0)?;
                assert_eq!(empty.data_type(), &DataType::Date32);
                assert!(empty.is_empty());
            }
            assert!(function(&[]).is_err());
        }
        Ok(())
    }

    #[test]
    fn test_spark_add_months() -> Result<()> {
        let date = |year, month, day| {
            NaiveDate::from_ymd_opt(year, month, day)
                .expect("test date must be valid")
                .to_epoch_days()
        };
        let cases = [
            (date(2016, 8, 31), 1, date(2016, 9, 30)),
            (date(2024, 1, 31), 1, date(2024, 2, 29)),
            (date(2023, 1, 31), 1, date(2023, 2, 28)),
            (date(2024, 3, 31), -1, date(2024, 2, 29)),
            (date(2024, 2, 29), 12, date(2025, 2, 28)),
            (date(2024, 2, 29), 1, date(2024, 3, 29)),
            (date(2024, 12, 31), 2, date(2025, 2, 28)),
            (date(1969, 12, 31), -13, date(1968, 11, 30)),
            (date(0, 1, 31), 1, date(0, 2, 29)),
            (date(-1, 12, 31), 2, date(0, 2, 29)),
            (i32::MAX, 0, i32::MAX),
            (i32::MIN, 0, i32::MIN),
            (100000000, -4800, 100000000 - 146097),
            (-100000000, 4800, -100000000 + 146097),
            (0, 4800, 146097),
            (0, -4800, -146097),
        ];
        let dates = Date32Array::from_iter(cases.iter().map(|c| Some(c.0)).chain([None, Some(0)]));
        let months = Int32Array::from_iter(
            cases
                .iter()
                .map(|c| Some(c.1))
                .chain([Some(i32::MAX), None]),
        );
        let expected: ArrayRef = Arc::new(Date32Array::from_iter(
            cases.iter().map(|c| Some(c.2)).chain([None, None]),
        ));
        let function = crate::create_auron_ext_function("Spark_AddMonths", 0)?;
        for check_overflow in [false, true] {
            let args = [
                ColumnarValue::Array(Arc::new(dates.clone())),
                ColumnarValue::Array(Arc::new(months.clone())),
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(check_overflow))),
            ];
            assert_eq!(&function(&args)?.into_array(expected.len())?, &expected);
            let sliced_args = [
                ColumnarValue::Array(Arc::new(dates.slice(1, dates.len() - 1))),
                ColumnarValue::Array(Arc::new(months.slice(1, months.len() - 1))),
                args[2].clone(),
            ];
            assert_eq!(
                &function(&sliced_args)?.into_array(expected.len() - 1)?,
                &expected.slice(1, expected.len() - 1)
            );
        }
        Ok(())
    }

    #[test]
    fn test_spark_add_months_shapes_and_overflow() -> Result<()> {
        let function = crate::create_auron_ext_function("Spark_AddMonths", 0)?;
        let check_overflow = ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)));
        let start = ColumnarValue::Scalar(ScalarValue::Date32(Some(0)));
        let offset = ColumnarValue::Scalar(ScalarValue::Int32(Some(1)));
        for (dates, months, expected) in [
            (
                start.clone(),
                ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1), None, Some(-1)]))),
                vec![Some(31), None, Some(-31)],
            ),
            (
                ColumnarValue::Array(Arc::new(Date32Array::from(vec![Some(0), None]))),
                offset.clone(),
                vec![Some(31), None],
            ),
            (
                ColumnarValue::Array(Arc::new(Date32Array::from(Vec::<i32>::new()))),
                offset.clone(),
                vec![],
            ),
        ] {
            let expected: ArrayRef = Arc::new(Date32Array::from(expected));
            assert_eq!(
                &function(&[dates, months, check_overflow.clone()])?.into_array(expected.len())?,
                &expected
            );
        }
        assert!(matches!(
            function(&[start, offset, check_overflow.clone()])?,
            ColumnarValue::Scalar(ScalarValue::Date32(Some(31)))
        ));
        for (days, months) in [(None, Some(i32::MIN)), (Some(i32::MAX), None)] {
            assert!(matches!(
                function(&[
                    ColumnarValue::Scalar(ScalarValue::Date32(days)),
                    ColumnarValue::Scalar(ScalarValue::Int32(months)),
                    check_overflow.clone(),
                ])?,
                ColumnarValue::Scalar(ScalarValue::Date32(None))
            ));
        }
        // Spark 3.0 uses LocalDate.plusMonths(...).toEpochDay.toInt.
        for (days, months, wrapped) in [
            (i32::MAX, 1, -2147483618),
            (i32::MIN, -1, 2147483617),
            (0, i32::MAX, 938181888),
            (0, i32::MIN, -938181920),
        ] {
            let mut args = [
                ColumnarValue::Scalar(ScalarValue::Date32(Some(days))),
                ColumnarValue::Scalar(ScalarValue::Int32(Some(months))),
                check_overflow.clone(),
            ];
            assert!(
                function(&args)
                    .expect_err("date overflow must fail")
                    .to_string()
                    .contains("overflow")
            );
            args[2] = ColumnarValue::Scalar(ScalarValue::Boolean(Some(false)));
            assert!(matches!(
                function(&args)?,
                ColumnarValue::Scalar(ScalarValue::Date32(Some(value))) if value == wrapped
            ));
        }
        assert!(function(&[]).is_err());
        assert!(
            function(&[
                check_overflow.clone(),
                check_overflow,
                ColumnarValue::Scalar(ScalarValue::Boolean(None))
            ])
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_spark_make_date_null_and_invalid_inputs() -> Result<()> {
        let result = spark_make_date(&[
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![
                Some(2025),
                Some(2024),
                Some(2024),
                None,
                Some(2024),
            ]))),
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![
                Some(3),
                None,
                Some(2),
                Some(7),
                Some(7),
            ]))),
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![
                Some(1),
                Some(2),
                Some(30),
                Some(15),
                None,
            ]))),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))),
        ])?
        .into_array(5)?;
        let expected: ArrayRef =
            Arc::new(Date32Array::from(vec![Some(20148), None, None, None, None]));

        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_spark_make_date_scalar_and_ansi_error() -> Result<()> {
        let null_result = spark_make_date(&[
            ColumnarValue::Scalar(ScalarValue::Int32(None)),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(7))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(15))),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
        ])?;
        assert!(matches!(
            null_result,
            ColumnarValue::Scalar(ScalarValue::Date32(None))
        ));

        let error = spark_make_date(&[
            ColumnarValue::Scalar(ScalarValue::Int32(Some(2024))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(13))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))),
        ]);
        assert!(matches!(
            error,
            Err(DataFusionError::Execution(message))
                if message.contains("Invalid value for make_date")
        ));
        Ok(())
    }

    #[test]
    fn test_spark_make_date_rejects_non_int32_inputs() {
        let error = spark_make_date(&[
            ColumnarValue::Scalar(ScalarValue::Int64(Some(2024))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(false))),
        ]);

        assert!(matches!(
            error,
            Err(DataFusionError::Execution(message))
                if message.contains("year must be Int32")
        ));
    }

    #[test]
    fn test_spark_dayofweek() -> Result<()> {
        let input = Arc::new(Date32Array::from(vec![
            Some(-1),
            Some(0),
            Some(2),
            Some(3),
            Some(4),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(4),
            Some(5),
            Some(7),
            Some(1),
            Some(2),
            None,
        ]));
        assert_eq!(&spark_dayofweek(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_weekofyear() -> Result<()> {
        let input = Arc::new(Date32Array::from(vec![
            Some(0),
            Some(4017),
            Some(16801),
            Some(17167),
            Some(14455),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(1),
            Some(53),
            Some(52),
            Some(31),
            None,
        ]));
        assert_eq!(&spark_weekofyear(&args)?.into_array(1)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_weekofyear_with_timezone() -> Result<()> {
        // In America/New_York:
        // 2021-01-04 04:30:00 UTC -> 2021-01-03 23:30:00 local -> ISO week 53
        // 2021-01-04 05:30:00 UTC -> 2021-01-04 00:30:00 local -> ISO week 1
        let input = Arc::new(TimestampMillisecondArray::from(vec![
            Some(utc_ms(2021, 1, 4, 4, 30, 0)),
            Some(utc_ms(2021, 1, 4, 5, 30, 0)),
            None,
        ]));
        let args = vec![
            ColumnarValue::Array(input),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/New_York".to_string()))),
        ];
        let expected_ret: ArrayRef = Arc::new(Int32Array::from(vec![Some(53), Some(1), None]));
        assert_eq!(&spark_weekofyear(&args)?.into_array(3)?, &expected_ret);
        Ok(())
    }

    #[test]
    fn test_spark_weekofyear_invalid_timezone() {
        let input = Arc::new(TimestampMillisecondArray::from(vec![Some(utc_ms(
            2021, 1, 4, 5, 30, 0,
        ))]));
        let args = vec![
            ColumnarValue::Array(input),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Mars/Olympus".to_string()))),
        ];

        let err =
            spark_weekofyear(&args).expect_err("spark_weekofyear should fail for invalid timezone");
        assert!(err.to_string().contains("invalid timezone"));
    }

    #[test]
    fn test_spark_quarter_basic() -> Result<()> {
        // Date32 days relative to 1970-01-01:
        //  0   -> 1970-01-01 (Q1)
        //  40  -> ~1970-02-10 (Q1)
        // 100  -> ~1970-04-11 (Q2)
        // 200  -> ~1970-07-20 (Q3)
        // 300  -> ~1970-10-28 (Q4)
        let input = Arc::new(Date32Array::from(vec![
            Some(0),
            Some(40),
            Some(100),
            Some(200),
            Some(300),
            None,
        ]));
        let args = vec![ColumnarValue::Array(input)];
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![
            Some(1),
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            None,
        ]));

        let out = spark_quarter(&args)?.into_array(1)?;
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_spark_quarter_null_only() -> Result<()> {
        // Ensure NULL propagation
        let input = Arc::new(Date32Array::from(vec![None, None]));
        let args = vec![ColumnarValue::Array(input)];
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![None, None]));

        let out = spark_quarter(&args)?.into_array(1)?;
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[inline]
    fn arc_tz(s: &str) -> Option<Arc<str>> {
        Some(Arc::<str>::from(s))
    }

    #[inline]
    fn ms(h: i64, m: i64, s: i64) -> i64 {
        (h * 3600 + m * 60 + s) * 1000
    }

    /// Build ms since epoch helper
    fn hms_to_ms(h: i64, m: i64, s: i64) -> i64 {
        (h * 3600 + m * 60 + s) * 1000
    }

    #[test]
    fn test_spark_hour_minute_second_basic_from_ts() -> Result<()> {
        // 0ms -> 1970-01-01 00:00:00 UTC
        // 5025000ms -> 1970-01-01 01:23:45 UTC
        let ts = Arc::new(TimestampMillisecondArray::from(vec![
            Some(0),
            Some(hms_to_ms(1, 23, 45)),
            None,
        ]));

        let args = vec![ColumnarValue::Array(ts.clone())];

        // hour()
        let expected_h: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), Some(1), None]));
        let out_h = spark_hour(&args)?.into_array(1)?;
        assert_eq!(&out_h, &expected_h);

        // minute()
        let expected_m: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), Some(23), None]));
        let out_m = spark_minute(&args)?.into_array(1)?;
        assert_eq!(&out_m, &expected_m);

        // second()
        let expected_s: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), Some(45), None]));
        let out_s = spark_second(&args)?.into_array(1)?;
        assert_eq!(&out_s, &expected_s);

        Ok(())
    }

    #[test]
    fn test_spark_timeparts_from_date32_midnight() -> Result<()> {
        let d = Arc::new(Date32Array::from(vec![Some(0), Some(1), None]));
        let args = vec![ColumnarValue::Array(d)];

        // hour(date) -> 0
        let expected_h: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), Some(0), None]));
        let out_h = spark_hour(&args)?.into_array(1)?;
        assert_eq!(&out_h, &expected_h);

        // minute(date) -> 0
        let expected_m: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), Some(0), None]));
        let out_m = spark_minute(&args)?.into_array(1)?;
        assert_eq!(&out_m, &expected_m);

        // second(date) -> 0
        let expected_s: ArrayRef = Arc::new(Int32Array::from(vec![Some(0), Some(0), None]));
        let out_s = spark_second(&args)?.into_array(1)?;
        assert_eq!(&out_s, &expected_s);

        Ok(())
    }

    #[test]
    fn test_spark_timeparts_scalar_vs_array_consistency() -> Result<()> {
        // 1970-01-01 12:34:56 UTC
        let ms = hms_to_ms(12, 34, 56);

        // Scalar
        let out_h_scalar = spark_hour(&[ColumnarValue::Scalar(
            datafusion::common::ScalarValue::TimestampMillisecond(Some(ms), None),
        )])?
        .into_array(1)?;
        let out_m_scalar = spark_minute(&[ColumnarValue::Scalar(
            datafusion::common::ScalarValue::TimestampMillisecond(Some(ms), None),
        )])?
        .into_array(1)?;
        let out_s_scalar = spark_second(&[ColumnarValue::Scalar(
            datafusion::common::ScalarValue::TimestampMillisecond(Some(ms), None),
        )])?
        .into_array(1)?;

        // Array
        let arr = Arc::new(TimestampMillisecondArray::from(vec![Some(ms)]));
        let out_h_array = spark_hour(&[ColumnarValue::Array(arr.clone())])?.into_array(1)?;
        let out_m_array = spark_minute(&[ColumnarValue::Array(arr.clone())])?.into_array(1)?;
        let out_s_array = spark_second(&[ColumnarValue::Array(arr)])?.into_array(1)?;

        assert_eq!(&out_h_scalar, &out_h_array);
        assert_eq!(&out_m_scalar, &out_m_array);
        assert_eq!(&out_s_scalar, &out_s_array);

        Ok(())
    }

    #[test]
    fn test_spark_timeparts_pre_epoch_negative_ms() -> Result<()> {
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(-1000)]));
        let args = vec![ColumnarValue::Array(ts)];

        let expected_h: ArrayRef = Arc::new(Int32Array::from(vec![Some(23)]));
        let expected_m: ArrayRef = Arc::new(Int32Array::from(vec![Some(59)]));
        let expected_s: ArrayRef = Arc::new(Int32Array::from(vec![Some(59)]));

        let out_h = spark_hour(&args)?.into_array(1)?;
        let out_m = spark_minute(&args)?.into_array(1)?;
        let out_s = spark_second(&args)?.into_array(1)?;

        assert_eq!(&out_h, &expected_h);
        assert_eq!(&out_m, &expected_m);
        assert_eq!(&out_s, &expected_s);

        Ok(())
    }

    #[test]
    fn test_spark_timeparts_null_only() -> Result<()> {
        let ts = Arc::new(TimestampMillisecondArray::from(vec![None, None]));
        let args = vec![ColumnarValue::Array(ts)];

        let expected: ArrayRef = Arc::new(Int32Array::from(vec![None, None]));

        let out_h = spark_hour(&args)?.into_array(1)?;
        let out_m = spark_minute(&args)?.into_array(1)?;
        let out_s = spark_second(&args)?.into_array(1)?;

        assert_eq!(&out_h, &expected);
        assert_eq!(&out_m, &expected);
        assert_eq!(&out_s, &expected);

        Ok(())
    }

    #[test]
    fn test_hour_utc_vs_shanghai() -> Result<()> {
        // 1970-01-01 00:00:00 UTC
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(0)]));

        // default (None) -> UTC
        let out_utc = spark_hour(&[ColumnarValue::Array(ts.clone())])?.into_array(1)?;
        let expected_utc: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        assert_eq!(&out_utc, &expected_utc);

        let out_cst = spark_hour(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Shanghai".to_string()))),
        ])?
        .into_array(1)?;
        let expected_cst: ArrayRef = Arc::new(Int32Array::from(vec![Some(8)]));
        assert_eq!(&out_cst, &expected_cst);

        Ok(())
    }

    #[test]
    fn test_hour_scalar_vs_array_and_explicit_utc() -> Result<()> {
        // 1970-01-01 12:34:56 UTC
        let ts_ms = ms(12, 34, 56);

        let out_scalar = spark_hour(&[ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(
            Some(ts_ms),
            arc_tz("UTC"),
        ))])?
        .into_array(1)?;

        // Array + default (None = UTC)
        let arr = Arc::new(TimestampMillisecondArray::from(vec![Some(ts_ms)]));
        let out_array = spark_hour(&[ColumnarValue::Array(arr)])?.into_array(1)?;

        let expected: ArrayRef = Arc::new(Int32Array::from(vec![Some(12)]));
        assert_eq!(&out_scalar, &expected);
        assert_eq!(&out_array, &expected);
        Ok(())
    }

    /// Helper: build epoch ms from a UTC calendar time.
    fn utc_ms(y: i32, mo: u32, d: u32, h: u32, m: u32, s: u32) -> i64 {
        // chrono 0.4: with_ymd_and_hms(...).single() for strictness
        Utc.with_ymd_and_hms(y, mo, d, h, m, s)
            .single()
            .expect("valid UTC datetime")
            .timestamp_millis()
    }

    #[test]
    fn test_minute_second_utc_vs_shanghai_and_kolkata() -> Result<()> {
        // epoch 0 -> 1970-01-01 00:00:00 UTC
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(0)]));

        // Default (None) -> UTC
        let out_min_utc = spark_minute(&[ColumnarValue::Array(ts.clone())])?.into_array(1)?;
        let out_sec_utc = spark_second(&[ColumnarValue::Array(ts.clone())])?.into_array(1)?;

        let expected_min_utc: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        let expected_sec_utc: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        assert_eq!(&out_min_utc, &expected_min_utc);
        assert_eq!(&out_sec_utc, &expected_sec_utc);

        // Asia/Shanghai (+08:00) -> 08:00:00 local => minute=0, second=0
        let out_min_cst = spark_minute(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Shanghai".to_string()))),
        ])?
        .into_array(1)?;
        let out_sec_cst = spark_second(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Shanghai".to_string()))),
        ])?
        .into_array(1)?;
        let expected_min_cst: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        let expected_sec_cst: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        assert_eq!(&out_min_cst, &expected_min_cst);
        assert_eq!(&out_sec_cst, &expected_sec_cst);

        // Asia/Kolkata (+05:30) -> 05:30:00 local => minute=30, second=0
        let out_min_kol = spark_minute(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Kolkata".to_string()))),
        ])?
        .into_array(1)?;
        let out_sec_kol = spark_second(&[
            ColumnarValue::Array(ts),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Kolkata".to_string()))),
        ])?
        .into_array(1)?;
        let expected_min_kol: ArrayRef = Arc::new(Int32Array::from(vec![Some(30)]));
        let expected_sec_kol: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        assert_eq!(&out_min_kol, &expected_min_kol);
        assert_eq!(&out_sec_kol, &expected_sec_kol);

        Ok(())
    }

    #[test]
    fn test_minute_second_nonwhole_offset_kathmandu() -> Result<()> {
        // 1970-01-01 00:00:00 UTC -> Asia/Kathmandu was +05:30
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(0)]));

        let out_min = spark_minute(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Kathmandu".to_string()))),
        ])?
        .into_array(1)?;
        let out_sec = spark_second(&[
            ColumnarValue::Array(ts),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Kathmandu".to_string()))),
        ])?
        .into_array(1)?;

        let expected_min: ArrayRef = Arc::new(Int32Array::from(vec![Some(30)]));
        let expected_sec: ArrayRef = Arc::new(Int32Array::from(vec![Some(0)]));
        assert_eq!(&out_min, &expected_min);
        assert_eq!(&out_sec, &expected_sec);
        Ok(())
    }

    #[test]
    fn test_minute_second_dst_spring_forward_newyork() -> Result<()> {
        // America/New_York DST starts on 2019-03-10.
        // Local time jumps from 01:59:59 to 03:00:00 (02:00:00 - 02:59:59 does not
        // exist).

        // 2019-03-10 06:59:59 UTC -> 01:59:59 local (EST, UTC-5)
        let t1 = utc_ms(2019, 3, 10, 6, 59, 59);
        // 2019-03-10 07:00:00 UTC -> 03:00:00 local (EDT, UTC-4)
        let t2 = utc_ms(2019, 3, 10, 7, 0, 0);

        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(t1), Some(t2)]));

        let out_min = spark_minute(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/New_York".to_string()))),
        ])?
        .into_array(2)?;
        let out_sec = spark_second(&[
            ColumnarValue::Array(ts.clone()),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/New_York".to_string()))),
        ])?
        .into_array(2)?;

        let expected_min: ArrayRef = Arc::new(Int32Array::from(vec![Some(59), Some(0)]));
        let expected_sec: ArrayRef = Arc::new(Int32Array::from(vec![Some(59), Some(0)]));

        assert_eq!(&out_min, &expected_min);
        assert_eq!(&out_sec, &expected_sec);

        Ok(())
    }

    fn months_between_args(
        timestamp1_ms: Option<i64>,
        timestamp2_ms: Option<i64>,
        round_off: Option<bool>,
        timezone: Option<&str>,
    ) -> [ColumnarValue; 4] {
        [
            ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(timestamp1_ms, None)),
            ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(timestamp2_ms, None)),
            ColumnarValue::Scalar(ScalarValue::Boolean(round_off)),
            ColumnarValue::Scalar(ScalarValue::Utf8(timezone.map(str::to_string))),
        ]
    }

    #[test]
    fn test_spark_months_between_ignores_time_for_same_day() -> Result<()> {
        let out = spark_months_between(&months_between_args(
            Some(utc_ms(2024, 3, 15, 23, 59, 59)),
            Some(utc_ms(2024, 1, 15, 0, 0, 0)),
            Some(true),
            Some("UTC"),
        ))?
        .into_array(1)?;

        let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.0)]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_spark_months_between_ignores_time_for_last_day_of_month() -> Result<()> {
        let out = spark_months_between(&months_between_args(
            Some(utc_ms(2024, 2, 29, 12, 0, 0)),
            Some(utc_ms(2024, 1, 31, 0, 0, 0)),
            Some(true),
            Some("UTC"),
        ))?
        .into_array(1)?;

        let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.0)]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_spark_months_between_fractional_rounding() -> Result<()> {
        let rounded = spark_months_between(&months_between_args(
            Some(utc_ms(2024, 3, 2, 12, 0, 0)),
            Some(utc_ms(2024, 1, 1, 0, 0, 0)),
            Some(true),
            Some("UTC"),
        ))?
        .into_array(1)?;
        let expected_rounded: ArrayRef = Arc::new(Float64Array::from(vec![Some(2.0483871)]));
        assert_eq!(&rounded, &expected_rounded);

        let unrounded = spark_months_between(&months_between_args(
            Some(utc_ms(2024, 3, 2, 12, 0, 0)),
            Some(utc_ms(2024, 1, 1, 0, 0, 0)),
            Some(false),
            Some("UTC"),
        ))?
        .into_array(1)?;
        let unrounded = unrounded
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("months_between should return Float64Array");
        assert!((unrounded.value(0) - 2.0483870967741935).abs() < 1e-12);
        Ok(())
    }

    #[test]
    fn test_spark_months_between_respects_dst_gap_in_session_timezone() -> Result<()> {
        let out = spark_months_between(&months_between_args(
            // 2024-03-10 07:30:00 UTC -> 2024-03-10 03:30:00 local in America/New_York.
            // The 02:00-02:59 hour does not exist on this day due to spring-forward DST.
            Some(utc_ms(2024, 3, 10, 7, 30, 0)),
            // 2024-02-09 06:30:00 UTC -> 2024-02-09 01:30:00 local.
            Some(utc_ms(2024, 2, 9, 6, 30, 0)),
            Some(false),
            Some("America/New_York"),
        ))?
        .into_array(1)?;

        let out = out
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("months_between should return Float64Array");
        assert!((out.value(0) - 1.0336021505376345).abs() < 1e-12);
        Ok(())
    }

    #[test]
    fn test_spark_months_between_negative_when_timestamp1_is_earlier() -> Result<()> {
        let out = spark_months_between(&months_between_args(
            Some(utc_ms(2024, 1, 15, 0, 0, 0)),
            Some(utc_ms(2024, 3, 15, 23, 59, 59)),
            Some(true),
            Some("UTC"),
        ))?
        .into_array(1)?;

        let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(-2.0)]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_spark_months_between_fractional_rounding_keeps_negative_sign() -> Result<()> {
        let out = spark_months_between(&months_between_args(
            Some(utc_ms(2024, 1, 1, 0, 0, 0)),
            Some(utc_ms(2024, 3, 2, 12, 0, 0)),
            Some(true),
            Some("UTC"),
        ))?
        .into_array(1)?;

        let expected: ArrayRef = Arc::new(Float64Array::from(vec![Some(-2.0483871)]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_spark_months_between_null_propagation() -> Result<()> {
        let out = spark_months_between(&months_between_args(
            None,
            Some(utc_ms(2024, 1, 1, 0, 0, 0)),
            Some(true),
            Some("UTC"),
        ))?
        .into_array(1)?;

        let expected: ArrayRef = Arc::new(Float64Array::from(vec![None]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_year_month_day_with_tz_new_york() -> Result<()> {
        // 04:30 UTC on Jan 4 is 23:30 on Jan 3 in New York
        let epoch = utc_ms(2021, 1, 4, 4, 30, 0);
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(epoch)]));
        let tz = ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/New_York".to_string())));

        let out_year =
            spark_year(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_month =
            spark_month(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_day = spark_day(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;

        let expected_year: ArrayRef = Arc::new(Int32Array::from(vec![Some(2021)]));
        let expected_month: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        let expected_day: ArrayRef = Arc::new(Int32Array::from(vec![Some(3)]));

        assert_eq!(&out_year, &expected_year);
        assert_eq!(&out_month, &expected_month);
        assert_eq!(&out_day, &expected_day);
        Ok(())
    }

    #[test]
    fn test_dayofweek_with_tz_new_york() -> Result<()> {
        // Same instant as above; Jan 3 2021 is a Sunday (=1 in Spark)
        let epoch = utc_ms(2021, 1, 4, 4, 30, 0);
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(epoch)]));
        let tz = ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/New_York".to_string())));

        let out = spark_dayofweek(&[ColumnarValue::Array(ts), tz])?.into_array(1)?;
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_quarter_with_tz_boundary() -> Result<()> {
        // 03:00 UTC on Apr 1 is 23:00 on Mar 31 in New York → Q1, not Q2
        let epoch = utc_ms(2021, 4, 1, 3, 0, 0);
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(epoch)]));
        let tz = ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/New_York".to_string())));

        let out = spark_quarter(&[ColumnarValue::Array(ts), tz])?.into_array(1)?;
        let expected: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        assert_eq!(&out, &expected);
        Ok(())
    }

    #[test]
    fn test_date_parts_with_shanghai() -> Result<()> {
        // 17:00 UTC on Dec 31 is 01:00 on Jan 1 in Shanghai → crosses year boundary
        let epoch = utc_ms(2021, 12, 31, 17, 0, 0);
        let ts = Arc::new(TimestampMillisecondArray::from(vec![Some(epoch)]));
        let tz = ColumnarValue::Scalar(ScalarValue::Utf8(Some("Asia/Shanghai".to_string())));

        let out_year =
            spark_year(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_month =
            spark_month(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_day = spark_day(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_doy =
            spark_dayofyear(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_quarter =
            spark_quarter(&[ColumnarValue::Array(ts.clone()), tz.clone()])?.into_array(1)?;
        let out_dow = spark_dayofweek(&[ColumnarValue::Array(ts), tz])?.into_array(1)?;

        let expected_year: ArrayRef = Arc::new(Int32Array::from(vec![Some(2022)]));
        let expected_month: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        let expected_day: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        let expected_doy: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        let expected_quarter: ArrayRef = Arc::new(Int32Array::from(vec![Some(1)]));
        let expected_dow: ArrayRef = Arc::new(Int32Array::from(vec![Some(7)])); // Saturday

        assert_eq!(&out_year, &expected_year);
        assert_eq!(&out_month, &expected_month);
        assert_eq!(&out_day, &expected_day);
        assert_eq!(&out_doy, &expected_doy);
        assert_eq!(&out_quarter, &expected_quarter);
        assert_eq!(&out_dow, &expected_dow);
        Ok(())
    }

    #[test]
    fn test_date_parts_null_tz_unchanged() -> Result<()> {
        let input = Arc::new(Date32Array::from(vec![Some(0), Some(100), None]));
        let null_tz = ColumnarValue::Scalar(ScalarValue::Utf8(None));

        let out_year =
            spark_year(&[ColumnarValue::Array(input.clone()), null_tz.clone()])?.into_array(1)?;
        let out_no_tz = spark_year(&[ColumnarValue::Array(input.clone())])?.into_array(1)?;
        assert_eq!(&out_year, &out_no_tz);

        let out_month =
            spark_month(&[ColumnarValue::Array(input.clone()), null_tz.clone()])?.into_array(1)?;
        let out_no_tz = spark_month(&[ColumnarValue::Array(input.clone())])?.into_array(1)?;
        assert_eq!(&out_month, &out_no_tz);

        let out_day =
            spark_day(&[ColumnarValue::Array(input.clone()), null_tz.clone()])?.into_array(1)?;
        let out_no_tz = spark_day(&[ColumnarValue::Array(input)])?.into_array(1)?;
        assert_eq!(&out_day, &out_no_tz);

        Ok(())
    }
}
