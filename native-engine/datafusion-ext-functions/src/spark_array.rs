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

//! Array expressions

use std::{cmp::Ordering, collections::HashSet, ops::Range, sync::Arc};

use arrow::{
    array::{
        Array, ArrayBuilder, ArrayRef, BooleanArray, Float32Array, Float64Array, Int64Array,
        ListArray, MutableArrayData, PrimitiveArray, PrimitiveBuilder, make_array,
    },
    buffer::{NullBuffer, OffsetBuffer, ScalarBuffer},
    datatypes::{ArrowPrimitiveType, DataType, Field, Float32Type, Float64Type},
    row::{RowConverter, SortField},
};
use datafusion::{
    common::{Result, ScalarValue},
    logical_expr::ColumnarValue,
};
use datafusion_ext_commons::{
    arrow::eq_comparator::{DynEqComparator, make_eq_comparator},
    df_execution_err, downcast_any,
    scalar_value::compacted_scalar_value_from_array,
    spark_float::{canonical_nan, canonicalize_nans, spark_float_cmp},
};
use num::Float;

pub fn array_distinct(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 1 {
        return df_execution_err!("array_distinct requires exactly 1 argument");
    }
    let array = columnar_value_to_list_array(&args[0])?;
    if array.value_type().is_nested() {
        return df_execution_err!("array_distinct does not support nested element types");
    }

    let values = canonicalize_nans(array.values())?;
    let converter = RowConverter::new(vec![SortField::new(values.data_type().clone())])?;
    let rows = converter.convert_columns(&[Arc::clone(&values)])?;
    let data = values.to_data();
    let mut output = MutableArrayData::new(vec![&data], false, values.len());
    let mut offsets = Vec::with_capacity(array.len() + 1);
    let mut seen = HashSet::new();
    offsets.push(0i32);
    for row in 0..array.len() {
        seen.clear();
        if array.is_valid(row) {
            let start = array.value_offsets()[row] as usize;
            let end = array.value_offsets()[row + 1] as usize;
            for index in start..end {
                if seen.insert(rows.row(index)) {
                    output.extend(0, index, index + 1);
                }
            }
        }
        offsets.push(output.len() as i32);
    }
    let DataType::List(field) = array.data_type() else {
        return df_execution_err!("array_distinct requires a list");
    };
    let result: ArrayRef = Arc::new(ListArray::try_new(
        Arc::clone(field),
        OffsetBuffer::new(offsets.into()),
        make_array(output.freeze()),
        array.nulls().cloned(),
    )?);
    if matches!(args[0], ColumnarValue::Scalar(_)) {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

pub fn array_union(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return df_execution_err!("array_union requires exactly 2 arguments");
    }
    let left = columnar_value_to_list_array(&args[0])?;
    let right = columnar_value_to_list_array(&args[1])?;
    if left.value_type() != right.value_type() || left.value_type().is_nested() {
        return df_execution_err!("array_union requires matching non-nested element types");
    }
    let left_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
    let right_is_scalar = matches!(args[1], ColumnarValue::Scalar(_));
    let num_rows = match (left_is_scalar, right_is_scalar) {
        (true, _) => right.len(),
        (_, true) => left.len(),
        _ if left.len() == right.len() => left.len(),
        _ => return df_execution_err!("array_union requires matching array lengths"),
    };
    let left_data = left.values().to_data();
    let right_data = right.values().to_data();
    let mut values = MutableArrayData::new(vec![&left_data, &right_data], false, 0);
    let mut offsets = Vec::with_capacity(num_rows + 1);
    let mut validity = Vec::with_capacity(num_rows);
    offsets.push(0i32);
    for row in 0..num_rows {
        let left_row = if left_is_scalar { 0 } else { row };
        let right_row = if right_is_scalar { 0 } else { row };
        let valid = left.is_valid(left_row) && right.is_valid(right_row);
        validity.push(valid);
        if valid {
            values.extend(
                0,
                left.value_offsets()[left_row] as usize,
                left.value_offsets()[left_row + 1] as usize,
            );
            values.extend(
                1,
                right.value_offsets()[right_row] as usize,
                right.value_offsets()[right_row + 1] as usize,
            );
        }
        let Ok(offset) = i32::try_from(values.len()) else {
            return df_execution_err!("array_union result exceeds the List offset limit");
        };
        offsets.push(offset);
    }
    let DataType::List(left_field) = left.data_type() else {
        return df_execution_err!("array_union requires a list");
    };
    let DataType::List(right_field) = right.data_type() else {
        return df_execution_err!("array_union requires a list");
    };
    let field = left_field
        .as_ref()
        .clone()
        .with_nullable(left_field.is_nullable() || right_field.is_nullable());
    let concatenated = ListArray::try_new(
        Arc::new(field),
        OffsetBuffer::new(offsets.into()),
        make_array(values.freeze()),
        Some(NullBuffer::from(validity)),
    )?;
    let result = array_distinct(&[ColumnarValue::Array(Arc::new(concatenated))])?;
    if left_is_scalar && right_is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result.into_array(1)?,
            0,
        )?))
    } else {
        Ok(result)
    }
}

pub fn array_except(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return df_execution_err!("array_except requires exactly 2 arguments");
    }
    let left_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
    let right_is_scalar = matches!(args[1], ColumnarValue::Scalar(_));
    // Scalar lists stay one row to avoid copying their elements per input row.
    let left = columnar_value_to_list_array(&args[0])?;
    let right = columnar_value_to_list_array(&args[1])?;
    let num_rows = match (left_is_scalar, right_is_scalar) {
        (true, _) => right.len(),
        (_, true) => left.len(),
        _ if left.len() == right.len() => left.len(),
        _ => return df_execution_err!("array_except requires matching array lengths"),
    };
    if left.value_type() != right.value_type() {
        return df_execution_err!("array_except requires matching element types");
    }
    if left.value_type().is_nested() {
        return df_execution_err!("array_except does not support nested element types");
    }
    let DataType::List(field) = left.data_type() else {
        return df_execution_err!("array_except requires a list");
    };

    let rows = ListRowPairs {
        left: &left,
        right: &right,
        left_is_scalar,
        right_is_scalar,
        num_rows,
    };
    let (offsets, nulls, values) = match left.value_type() {
        DataType::Float32 => except_floats::<Float32Type>(&rows)?,
        DataType::Float64 => except_floats::<Float64Type>(&rows)?,
        _ => except_encoded(&rows)?,
    };
    let result: ArrayRef = Arc::new(ListArray::try_new(
        Arc::clone(field),
        offsets,
        values,
        Some(nulls),
    )?);
    if left_is_scalar && right_is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

struct ListRowPairs<'a> {
    left: &'a ListArray,
    right: &'a ListArray,
    left_is_scalar: bool,
    right_is_scalar: bool,
    num_rows: usize,
}

impl ListRowPairs<'_> {
    fn offsets_and_nulls(
        &self,
        mut append_row: impl FnMut(Range<usize>, Range<usize>) -> usize,
    ) -> Result<(OffsetBuffer<i32>, NullBuffer)> {
        let mut offsets = Vec::with_capacity(self.num_rows + 1);
        let mut valids = Vec::with_capacity(self.num_rows);
        let mut len = 0;
        offsets.push(0i32);
        for row in 0..self.num_rows {
            let l = if self.left_is_scalar { 0 } else { row };
            let r = if self.right_is_scalar { 0 } else { row };
            let valid = self.left.is_valid(l) && self.right.is_valid(r);
            valids.push(valid);
            if valid {
                len += append_row(value_range(self.left, l), value_range(self.right, r));
            }
            let Ok(offset) = i32::try_from(len) else {
                return df_execution_err!("array_except result exceeds i32 offsets");
            };
            offsets.push(offset);
        }
        Ok((OffsetBuffer::new(offsets.into()), NullBuffer::from(valids)))
    }
}

fn value_range(list: &ListArray, row: usize) -> Range<usize> {
    let offsets = list.value_offsets();
    offsets[row] as usize..offsets[row + 1] as usize
}

fn except_encoded(rows: &ListRowPairs) -> Result<(OffsetBuffer<i32>, NullBuffer, ArrayRef)> {
    let (left_base, left_values) = visible_values(rows.left);
    let (right_base, right_values) = visible_values(rows.right);
    let converter = RowConverter::new(vec![SortField::new(left_values.data_type().clone())])?;
    let left_rows = converter.convert_columns(&[Arc::clone(&left_values)])?;
    let right_rows = converter.convert_columns(&[right_values])?;
    let data = left_values.to_data();
    let mut output = MutableArrayData::new(vec![&data], false, left_values.len());
    // Seeded with the right elements, so each left element needs one lookup.
    let mut seen = HashSet::new();
    let (offsets, nulls) = rows.offsets_and_nulls(|left, right| {
        seen.clear();
        for index in right {
            seen.insert(right_rows.row(index - right_base));
        }
        let (start, end) = (left.start - left_base, left.end - left_base);
        let len = output.len();
        let mut run_start = start;
        for index in start..end {
            if !seen.insert(left_rows.row(index)) {
                if run_start < index {
                    output.extend(0, run_start, index);
                }
                run_start = index + 1;
            }
        }
        if run_start < end {
            output.extend(0, run_start, end);
        }
        output.len() - len
    })?;
    Ok((offsets, nulls, make_array(output.freeze())))
}

fn except_floats<T>(rows: &ListRowPairs) -> Result<(OffsetBuffer<i32>, NullBuffer, ArrayRef)>
where
    T: ArrowPrimitiveType,
    T::Native: Float + FloatBits,
{
    let left = downcast_any!(rows.left.values(), PrimitiveArray<T>)?;
    let right = downcast_any!(rows.right.values(), PrimitiveArray<T>)?;
    let mut output = PrimitiveBuilder::<T>::new();
    let mut seen = HashSet::new();
    let (offsets, nulls) = rows.offsets_and_nulls(|left_range, right_range| {
        seen.clear();
        for index in right_range {
            seen.insert(canonical_value(right, index).map(FloatBits::bits));
        }
        let len = output.len();
        for index in left_range {
            let value = canonical_value(left, index);
            if seen.insert(value.map(FloatBits::bits)) {
                output.append_option(value);
            }
        }
        output.len() - len
    })?;
    Ok((offsets, nulls, Arc::new(output.finish())))
}

trait FloatBits {
    fn bits(self) -> u64;
}

impl FloatBits for f32 {
    fn bits(self) -> u64 {
        self.to_bits().into()
    }
}

impl FloatBits for f64 {
    fn bits(self) -> u64 {
        self.to_bits()
    }
}

fn canonical_value<T>(values: &PrimitiveArray<T>, index: usize) -> Option<T::Native>
where
    T: ArrowPrimitiveType,
    T::Native: Float,
{
    values
        .is_valid(index)
        .then(|| canonical_nan(values.value(index)))
}

fn visible_values(list: &ListArray) -> (usize, ArrayRef) {
    let offsets = list.value_offsets();
    let start = offsets[0] as usize;
    let end = offsets[offsets.len() - 1] as usize;
    (start, list.values().slice(start, end - start))
}

pub fn array_contains(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return df_execution_err!("array_contains requires exactly 2 arguments");
    }
    let list_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
    let value_is_scalar = matches!(args[1], ColumnarValue::Scalar(_));
    // Keep scalar lists in one row to avoid copying their elements per input row.
    let arrays = args
        .iter()
        .map(|arg| arg.to_array(1))
        .collect::<Result<Vec<_>>>()?;
    let lists = downcast_any!(&arrays[0], ListArray)?;
    let elements = lists.values();
    let values = &arrays[1];
    let num_rows = match (list_is_scalar, value_is_scalar) {
        (true, _) => values.len(),
        (_, true) => lists.len(),
        _ if lists.len() == values.len() => lists.len(),
        _ => return df_execution_err!("array_contains requires matching array lengths"),
    };
    if elements.data_type() != values.data_type() {
        return df_execution_err!("array_contains requires matching element and value types");
    }
    let equals = spark_eq_comparator(elements, values)?;

    let result: ArrayRef = Arc::new(BooleanArray::from_iter((0..num_rows).map(|row| {
        let list_row = if list_is_scalar { 0 } else { row };
        let value_row = if value_is_scalar { 0 } else { row };
        if lists.is_null(list_row) || values.is_null(value_row) {
            return None;
        }
        let mut result = Some(false);
        let start = lists.value_offsets()[list_row] as usize;
        let end = lists.value_offsets()[list_row + 1] as usize;
        for index in start..end {
            if elements.is_null(index) {
                result = None;
            } else if equals(index, value_row) {
                return Some(true);
            }
        }
        result
    })));
    if list_is_scalar && value_is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

/// Returns the 1-based position of the first element equal to the search value
/// in each list, following Spark's `array_position`: a null list or null search
/// value yields null, null entries never match but still count toward the
/// position, no match yields 0, and floats treat NaN as equal to NaN and -0.0
/// as equal to 0.0.
pub fn array_position(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return df_execution_err!(
            "array_position requires exactly 2 arguments, got {}",
            args.len()
        );
    }
    let list_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
    let value_is_scalar = matches!(args[1], ColumnarValue::Scalar(_));
    // Scalars stay a single row so scalar list values are never copied per input
    // row.
    let lists = columnar_value_to_list_array(&args[0])?;
    let values = args[1].to_array(1)?;
    let num_rows = match (list_is_scalar, value_is_scalar) {
        (true, _) => values.len(),
        (false, true) => lists.len(),
        (false, false) if lists.len() == values.len() => lists.len(),
        (false, false) => {
            return df_execution_err!(
                "array_position requires matching array lengths, got {} and {}",
                lists.len(),
                values.len()
            );
        }
    };

    let elements = lists.values();
    let element_nulls = elements.logical_nulls();
    let value_nulls = values.logical_nulls();
    let equals: DynEqComparator = match (elements.data_type(), values.data_type()) {
        // all-null inputs never reach the comparator
        (DataType::Null, _) | (_, DataType::Null) => Box::new(|_, _| false),
        (left, right) if left != right => {
            return df_execution_err!(
                "array_position requires matching element and value types, got {left:?} and {right:?}"
            );
        }
        _ => spark_eq_comparator(elements, &values)?,
    };

    let offsets = lists.value_offsets();
    let result: ArrayRef = Arc::new(Int64Array::from_iter((0..num_rows).map(|row| {
        let list_row = if list_is_scalar { 0 } else { row };
        let value_row = if value_is_scalar { 0 } else { row };
        let value_is_null = value_nulls
            .as_ref()
            .is_some_and(|nulls| nulls.is_null(value_row));
        if lists.is_null(list_row) || value_is_null {
            return None;
        }
        let start = offsets[list_row] as usize;
        let end = offsets[list_row + 1] as usize;
        let position = (start..end).position(|index| {
            let element_is_null = element_nulls
                .as_ref()
                .is_some_and(|nulls| nulls.is_null(index));
            !element_is_null && equals(index, value_row)
        });
        Some(position.map_or(0, |position| position as i64 + 1))
    })));
    if list_is_scalar && value_is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

pub fn arrays_overlap(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 2 {
        return df_execution_err!("arrays_overlap requires exactly 2 arguments");
    }
    let left_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
    let right_is_scalar = matches!(args[1], ColumnarValue::Scalar(_));
    let lists = [
        columnar_value_to_list_array(&args[0])?,
        columnar_value_to_list_array(&args[1])?,
    ];
    let num_rows = match (left_is_scalar, right_is_scalar) {
        (true, _) => lists[1].len(),
        (_, true) => lists[0].len(),
        _ if lists[0].len() == lists[1].len() => lists[0].len(),
        _ => return df_execution_err!("arrays_overlap requires matching array lengths"),
    };
    let element_type = lists[0].value_type();
    if element_type != lists[1].value_type() {
        return df_execution_err!("arrays_overlap requires matching element types");
    }
    let converter = RowConverter::new(vec![SortField::new(element_type.clone())])?;
    let element_rows = lists
        .iter()
        .map(|list| Ok(converter.convert_columns(&[canonicalize_nans(list.values())?])?))
        .collect::<Result<Vec<_>>>()?;

    let mut seen = HashSet::new();
    let result: ArrayRef = Arc::new(BooleanArray::from_iter((0..num_rows).map(|row| {
        let rows = [
            if left_is_scalar { 0 } else { row },
            if right_is_scalar { 0 } else { row },
        ];
        if lists[0].is_null(rows[0]) || lists[1].is_null(rows[1]) {
            return None;
        }
        let ranges = [0, 1].map(|i| {
            lists[i].value_offsets()[rows[i]] as usize
                ..lists[i].value_offsets()[rows[i] + 1] as usize
        });
        if ranges.iter().any(|range| range.is_empty()) {
            return Some(false);
        }
        let (smaller, bigger) = if ranges[0].len() <= ranges[1].len() {
            (0, 1)
        } else {
            (1, 0)
        };
        seen.clear();
        let mut has_null = false;
        for index in ranges[smaller].clone() {
            if lists[smaller].values().is_null(index) {
                has_null = true;
            } else {
                seen.insert(element_rows[smaller].row(index));
            }
        }
        for index in ranges[bigger].clone() {
            if lists[bigger].values().is_null(index) {
                has_null = true;
            } else if seen.contains(&element_rows[bigger].row(index)) {
                return Some(true);
            }
        }
        if has_null { None } else { Some(false) }
    })));
    if left_is_scalar && right_is_scalar {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

pub fn array_reverse(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 1 {
        return df_execution_err!("array_reverse requires exactly 1 argument");
    }
    match &args[0] {
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(reverse_list_array(
            downcast_any!(array, ListArray)?,
        )?)),
        ColumnarValue::Scalar(scalar) if scalar.is_null() => {
            Ok(ColumnarValue::Scalar(scalar.clone()))
        }
        ColumnarValue::Scalar(scalar) => match scalar.data_type() {
            DataType::List(_) => {
                let array = scalar.to_array()?;
                let reversed = reverse_list_array(downcast_any!(&array, ListArray)?)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &reversed, 0,
                )?))
            }
            data_type => df_execution_err!("array_reverse only supports list, got {data_type:?}"),
        },
    }
}

fn reverse_list_array(array: &ListArray) -> Result<ArrayRef> {
    let DataType::List(field) = array.data_type() else {
        return df_execution_err!(
            "array_reverse only supports list, got {:?}",
            array.data_type()
        );
    };

    let mut values = Vec::with_capacity(array.len());
    for row_idx in 0..array.len() {
        if array.is_null(row_idx) {
            values.push(ScalarValue::List(Arc::new(ListArray::new_null(
                field.clone(),
                1,
            ))));
        } else {
            let row = array.value(row_idx);
            let mut reversed = Vec::with_capacity(row.len());
            for value_idx in (0..row.len()).rev() {
                reversed.push(compacted_scalar_value_from_array(&row, value_idx)?);
            }
            values.push(ScalarValue::List(ScalarValue::new_list(
                &reversed,
                field.data_type(),
                field.is_nullable(),
            )));
        }
    }

    ScalarValue::iter_to_array(values)
}

fn as_list_array(array: &ArrayRef) -> Result<ListArray> {
    downcast_any!(array, ListArray).cloned()
}

fn columnar_value_to_list_array(arg: &ColumnarValue) -> Result<ListArray> {
    match arg {
        ColumnarValue::Array(array) if matches!(array.data_type(), DataType::Null) => {
            Ok(ListArray::new_null(
                Arc::new(Field::new_list_field(DataType::Null, true)),
                array.len(),
            ))
        }
        ColumnarValue::Array(array) => as_list_array(array),
        ColumnarValue::Scalar(scalar) if scalar.is_null() => {
            let list_field = match scalar.data_type() {
                DataType::List(field) => field,
                _ => Arc::new(Field::new_list_field(DataType::Null, true)),
            };
            Ok(ListArray::new_null(list_field, 1))
        }
        ColumnarValue::Scalar(scalar) => {
            let array = scalar.to_array()?;
            as_list_array(&array)
        }
    }
}

/// Compares `left[i]` with `right[j]` using Spark's equality: floats treat NaN
/// as equal to NaN and -0.0 as equal to 0.0, other types use
/// `make_eq_comparator`. Both arrays must have the same type, and callers must
/// skip null positions themselves.
fn spark_eq_comparator(left: &ArrayRef, right: &ArrayRef) -> Result<DynEqComparator> {
    macro_rules! float_eq {
        ($array_type:ty) => {{
            let left = downcast_any!(left, $array_type)?.values().clone();
            let right = downcast_any!(right, $array_type)?.values().clone();
            Box::new(move |i: usize, j: usize| {
                spark_float_cmp(left[i], right[j]) == Ordering::Equal
            }) as DynEqComparator
        }};
    }
    Ok(match left.data_type() {
        DataType::Float32 => float_eq!(Float32Array),
        DataType::Float64 => float_eq!(Float64Array),
        _ => make_eq_comparator(left.as_ref(), right.as_ref(), true)?,
    })
}

/// Flatten an array of arrays into a single array.
pub fn array_flatten(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    if args.len() != 1 {
        df_execution_err!("array_flatten expects one argument, got {}", args.len())?;
    }

    let outer = columnar_value_to_list_array(&args[0])?;
    let inner = as_list_array(&outer.values())?;
    let inner_values = inner.values();
    let inner_values_data = inner_values.to_data();
    let mut mutable = MutableArrayData::new(vec![&inner_values_data], true, inner_values.len());

    let mut offsets = Vec::with_capacity(outer.len() + 1);
    let mut valids = Vec::with_capacity(outer.len());
    let mut offset = 0i32;
    offsets.push(offset);

    for row_idx in 0..outer.len() {
        if outer.is_null(row_idx) {
            valids.push(false);
            offsets.push(offset);
            continue;
        }

        let outer_start = outer.value_offsets()[row_idx] as usize;
        let outer_end = outer.value_offsets()[row_idx + 1] as usize;
        let row_valid = (outer_start..outer_end).all(|inner_idx| inner.is_valid(inner_idx));

        valids.push(row_valid);
        if row_valid {
            let mut row_len = 0i32;
            for inner_idx in outer_start..outer_end {
                let inner_start = inner.value_offsets()[inner_idx] as usize;
                let inner_end = inner.value_offsets()[inner_idx + 1] as usize;
                mutable.extend(0, inner_start, inner_end);
                row_len += (inner_end - inner_start) as i32;
            }
            offset += row_len;
        }
        offsets.push(offset);
    }

    let values = make_array(mutable.freeze());
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    Ok(ColumnarValue::Array(Arc::new(ListArray::try_new(
        field,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        values,
        Some(NullBuffer::from(valids)),
    )?)))
}

#[cfg(test)]
mod test {
    use std::{error::Error, sync::Arc};

    use arrow::{
        array::{
            ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array, ListArray,
            NullArray, StringArray,
        },
        buffer::{NullBuffer, OffsetBuffer, ScalarBuffer},
        datatypes::{Field, Float32Type, Float64Type, Int32Type},
    };
    use datafusion::common::ScalarValue;

    use super::*;

    #[test]
    fn test_array_distinct_int_and_sliced_lists() -> Result<()> {
        let input = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(99)]),
            Some(vec![
                Some(3),
                Some(1),
                Some(3),
                None,
                Some(1),
                None,
                Some(2),
            ]),
            Some(vec![Some(2), Some(2), Some(1)]),
            Some(vec![]),
            None,
            Some(vec![None, None]),
        ]);
        let result =
            array_distinct(&[ColumnarValue::Array(Arc::new(input.slice(1, 5)))])?.into_array(5)?;
        let expected: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(3), Some(1), None, Some(2)]),
            Some(vec![Some(2), Some(1)]),
            Some(vec![]),
            None,
            Some(vec![None]),
        ]));
        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_distinct_sliced_values_and_field() -> Result<()> {
        let values = Int32Array::from(vec![Some(99), Some(2), Some(2), None, None, Some(1)]);
        let field = Arc::new(Field::new("element", DataType::Int32, true).with_metadata(
            std::collections::HashMap::from([("key".into(), "value".into())]),
        ));
        let input = ListArray::try_new(
            Arc::clone(&field),
            OffsetBuffer::new(vec![0, 2, 4, 5].into()),
            Arc::new(values.slice(1, 5)),
            Some(NullBuffer::from(vec![true, false, true])),
        )?;
        let expected: ArrayRef = Arc::new(ListArray::try_new(
            field,
            OffsetBuffer::new(vec![0, 1, 1, 2].into()),
            Arc::new(Int32Array::from(vec![2, 1])),
            input.nulls().cloned(),
        )?);
        let result = array_distinct(&[ColumnarValue::Array(Arc::new(input))])?.into_array(3)?;
        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_distinct_scalar_and_empty_batch() -> Result<()> {
        let input = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(2), None, Some(2), None, Some(1)]),
            Some(vec![]),
            None,
        ]);
        let input: ArrayRef = Arc::new(input);
        for row in 0..input.len() {
            let scalar = ScalarValue::try_from_array(&input, row)?;
            let result = array_distinct(&[ColumnarValue::Scalar(scalar)])?;
            assert!(matches!(result, ColumnarValue::Scalar(_)));
            let expected: ArrayRef = match row {
                0 => Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(2), None, Some(1)]),
                ])),
                _ => input.slice(row, 1),
            };
            assert_eq!(&result.into_array(1)?, &expected);
        }
        let empty = input.slice(0, 0);
        let result = array_distinct(&[ColumnarValue::Array(Arc::clone(&empty))])?.into_array(0)?;
        assert_eq!(&result, &empty);
        Ok(())
    }

    #[test]
    fn test_array_distinct_null_elements() -> Result<()> {
        let input: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Null, true)),
            OffsetBuffer::new(vec![0, 2, 2].into()),
            Arc::new(NullArray::new(2)),
            None,
        )?);
        let result = array_distinct(&[ColumnarValue::Array(input)])?.into_array(2)?;
        let result = downcast_any!(&result, ListArray)?;
        assert_eq!(result.value_offsets(), &[0, 1, 1]);
        assert_eq!(result.values().len(), 1);
        assert_eq!(result.values().logical_null_count(), 1);
        Ok(())
    }

    macro_rules! test_array_distinct_float {
        ($name:ident, $arrow_type:ty, $array_type:ty, $float_type:ty, $nan_bits:expr) => {
            #[test]
            fn $name() -> Result<()> {
                let input: ArrayRef =
                    Arc::new(ListArray::from_iter_primitive::<$arrow_type, _, _>(vec![
                        Some(vec![
                            Some(-0.0),
                            Some(0.0),
                            Some(-0.0),
                            Some(<$float_type>::from_bits($nan_bits)),
                            Some(-<$float_type>::NAN),
                            Some(<$float_type>::NAN),
                            None,
                            None,
                            Some(<$float_type>::INFINITY),
                            Some(<$float_type>::INFINITY),
                        ]),
                    ]));
                let result = array_distinct(&[ColumnarValue::Array(input)])?.into_array(1)?;
                let list = downcast_any!(&result, ListArray)?;
                let values = downcast_any!(list.values(), $array_type)?;
                assert_eq!(list.value_offsets(), &[0, 5]);
                assert_eq!(values.value(0).to_bits(), (-0.0 as $float_type).to_bits());
                assert_eq!(values.value(1).to_bits(), (0.0 as $float_type).to_bits());
                assert_eq!(values.value(2).to_bits(), <$float_type>::NAN.to_bits());
                assert!(values.is_null(3));
                assert_eq!(values.value(4), <$float_type>::INFINITY);
                Ok(())
            }
        };
    }

    test_array_distinct_float!(
        test_array_distinct_f32,
        Float32Type,
        Float32Array,
        f32,
        0x7fc0_0001
    );
    test_array_distinct_float!(
        test_array_distinct_f64,
        Float64Type,
        Float64Array,
        f64,
        0x7ff8_0000_0000_0001
    );

    #[test]
    fn test_array_distinct_invalid_arguments() {
        assert!(array_distinct(&[]).is_err());
        assert!(array_distinct(&[ColumnarValue::Scalar(ScalarValue::from(1))]).is_err());
        assert!(
            array_distinct(&[
                ColumnarValue::Scalar(ScalarValue::Null),
                ColumnarValue::Scalar(ScalarValue::Null),
            ])
            .is_err()
        );
    }

    #[test]
    fn test_array_union_nulls_and_slices() -> Result<()> {
        let left = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(99)]),
            Some(vec![Some(3), Some(1), Some(3)]),
            Some(vec![Some(1), None, Some(1)]),
            Some(vec![]),
            None,
            Some(vec![Some(1)]),
            Some(vec![]),
        ]);
        let right = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(98), Some(97)]),
            Some(vec![Some(1), Some(2), Some(2)]),
            Some(vec![None, Some(2), None]),
            Some(vec![Some(2), Some(2), Some(1)]),
            Some(vec![Some(1)]),
            None,
            Some(vec![]),
        ]);
        let result = array_union(&[
            ColumnarValue::Array(Arc::new(left.slice(1, 6))),
            ColumnarValue::Array(Arc::new(right.slice(1, 6))),
        ])?
        .into_array(6)?;
        let expected: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(3), Some(1), Some(2)]),
            Some(vec![Some(1), None, Some(2)]),
            Some(vec![Some(2), Some(1)]),
            None,
            None,
            Some(vec![]),
        ]));
        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_union_scalar_arguments_and_empty_batch() -> Result<()> {
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(3), Some(1), Some(3)]),
            Some(vec![]),
            None,
        ]));
        let scalar: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None, Some(2), None]),
        ]));
        let scalar = ColumnarValue::Scalar(ScalarValue::try_from_array(&scalar, 0)?);
        for scalar_first in [false, true] {
            let mut args = [ColumnarValue::Array(Arc::clone(&lists)), scalar.clone()];
            if scalar_first {
                args.swap(0, 1);
            }
            let result = array_union(&args)?.into_array(3)?;
            let expected: ArrayRef =
                Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(if scalar_first {
                        vec![Some(1), None, Some(2), Some(3)]
                    } else {
                        vec![Some(3), Some(1), None, Some(2)]
                    }),
                    Some(vec![Some(1), None, Some(2)]),
                    None,
                ]));
            assert_eq!(&result, &expected);
            let empty = ColumnarValue::Array(lists.slice(0, 0));
            let args = if scalar_first {
                [scalar.clone(), empty]
            } else {
                [empty, scalar.clone()]
            };
            assert_eq!(array_union(&args)?.into_array(0)?.len(), 0);
        }
        for row in 0..lists.len() {
            let list = ColumnarValue::Scalar(ScalarValue::try_from_array(&lists, row)?);
            let result = array_union(&[list.clone(), list])?;
            assert!(matches!(result, ColumnarValue::Scalar(_)));
            let expected: ArrayRef = match row {
                0 => Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                    Some(vec![Some(3), Some(1)]),
                ])),
                _ => lists.slice(row, 1),
            };
            assert_eq!(&result.into_array(1)?, &expected);
        }
        Ok(())
    }

    #[test]
    fn test_array_union_sliced_values_and_field() -> Result<()> {
        let left_field = Arc::new(Field::new("element", DataType::Int32, false).with_metadata(
            std::collections::HashMap::from([("key".into(), "value".into())]),
        ));
        let left_values = Int32Array::from(vec![99, 3, 1]);
        let left = ListArray::try_new(
            Arc::clone(&left_field),
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(left_values.slice(1, 2)),
            None,
        )?;
        let right_values = Int32Array::from(vec![Some(99), Some(1), None, None, Some(2)]);
        let right = ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::new(vec![0, 4].into()),
            Arc::new(right_values.slice(1, 4)),
            None,
        )?;
        let result = array_union(&[
            ColumnarValue::Array(Arc::new(left)),
            ColumnarValue::Array(Arc::new(right)),
        ])?
        .into_array(1)?;
        let expected: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(left_field.as_ref().clone().with_nullable(true)),
            OffsetBuffer::new(vec![0, 4].into()),
            Arc::new(Int32Array::from(vec![Some(3), Some(1), None, Some(2)])),
            None,
        )?);
        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_union_null_elements() -> Result<()> {
        let array: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Null, true)),
            OffsetBuffer::new(vec![0, 2, 2, 2].into()),
            Arc::new(NullArray::new(2)),
            Some(NullBuffer::from(vec![true, true, false])),
        )?);
        let result = array_union(&[
            ColumnarValue::Array(Arc::clone(&array)),
            ColumnarValue::Array(array),
        ])?
        .into_array(3)?;
        let result = downcast_any!(&result, ListArray)?;
        assert_eq!(result.value_offsets(), &[0, 1, 1, 1]);
        assert_eq!(result.values().logical_null_count(), 1);
        assert!(result.is_null(2));
        Ok(())
    }

    macro_rules! test_array_union_float {
        ($name:ident, $arrow_type:ty, $array_type:ty, $float_type:ty, $nan_bits:expr) => {
            #[test]
            fn $name() -> Result<()> {
                let left = ListArray::from_iter_primitive::<$arrow_type, _, _>(vec![Some(vec![
                    Some(-0.0),
                    Some(<$float_type>::from_bits($nan_bits)),
                    None,
                ])]);
                let right = ListArray::from_iter_primitive::<$arrow_type, _, _>(vec![Some(vec![
                    Some(0.0),
                    Some(-0.0),
                    Some(-<$float_type>::NAN),
                    None,
                    Some(<$float_type>::INFINITY),
                ])]);
                let result = array_union(&[
                    ColumnarValue::Array(Arc::new(left)),
                    ColumnarValue::Array(Arc::new(right)),
                ])?
                .into_array(1)?;
                let lists = downcast_any!(&result, ListArray)?;
                let values = downcast_any!(lists.values(), $array_type)?;
                assert_eq!(lists.value_offsets(), &[0, 5]);
                assert_eq!(values.value(0).to_bits(), (-0.0 as $float_type).to_bits());
                assert_eq!(values.value(1).to_bits(), <$float_type>::NAN.to_bits());
                assert!(values.is_null(2));
                assert_eq!(values.value(3).to_bits(), (0.0 as $float_type).to_bits());
                assert_eq!(values.value(4), <$float_type>::INFINITY);
                Ok(())
            }
        };
    }

    test_array_union_float!(
        test_array_union_f32,
        Float32Type,
        Float32Array,
        f32,
        0x7fc0_0001
    );
    test_array_union_float!(
        test_array_union_f64,
        Float64Type,
        Float64Array,
        f64,
        0x7ff8_0000_0000_0001
    );

    #[test]
    fn test_array_union_invalid_arguments() -> Result<()> {
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
        ]));
        let arg = ColumnarValue::Array(Arc::clone(&list));
        assert!(array_union(&[]).is_err());
        assert!(array_union(std::slice::from_ref(&arg)).is_err());
        assert!(array_union(&[arg.clone(), arg.clone(), arg.clone()]).is_err());
        assert!(array_union(&[arg.clone(), ColumnarValue::Scalar(1.into())]).is_err());
        assert!(array_union(&[arg.clone(), ColumnarValue::Array(list.slice(0, 0))]).is_err());
        let floats =
            ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![Some(1.0)])]);
        assert!(array_union(&[arg, ColumnarValue::Array(Arc::new(floats))]).is_err());
        let nested = ColumnarValue::Array(Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(list.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1].into()),
            list,
            None,
        )?));
        assert!(array_union(&[nested.clone(), nested]).is_err());
        Ok(())
    }

    fn int_lists(rows: Vec<Option<Vec<Option<i32>>>>) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(rows))
    }

    #[test]
    fn test_array_except_int() -> Result<()> {
        let left = int_lists(vec![
            Some(vec![Some(1), Some(2), Some(3), Some(2), Some(4)]),
            Some(vec![Some(1), None, Some(3), None]),
            Some(vec![Some(1), None]),
            Some(vec![]),
            Some(vec![Some(1), Some(1)]),
            None,
            Some(vec![Some(1)]),
        ]);
        let right = int_lists(vec![
            Some(vec![Some(2), Some(5)]),
            Some(vec![Some(3)]),
            Some(vec![None]),
            Some(vec![Some(1)]),
            Some(vec![]),
            Some(vec![Some(1)]),
            None,
        ]);
        let result = array_except(&[ColumnarValue::Array(left), ColumnarValue::Array(right)])?
            .into_array(7)?;
        let expected = int_lists(vec![
            Some(vec![Some(1), Some(3), Some(4)]),
            Some(vec![Some(1), None]),
            Some(vec![Some(1)]),
            Some(vec![]),
            Some(vec![Some(1)]),
            None,
            None,
        ]);
        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_except_scalar_arguments() -> Result<()> {
        let column = int_lists(vec![
            Some(vec![Some(1), Some(2), Some(1)]),
            Some(vec![Some(3), None, None]),
            None,
        ]);
        let scalar_source = int_lists(vec![
            Some(vec![Some(1), None]),
            Some(vec![Some(1), Some(2), None, Some(2)]),
        ]);
        let small = ScalarValue::try_from_array(&scalar_source, 0)?;
        let big = ScalarValue::try_from_array(&scalar_source, 1)?;

        let result = array_except(&[
            ColumnarValue::Array(Arc::clone(&column)),
            ColumnarValue::Scalar(small.clone()),
        ])?
        .into_array(3)?;
        let expected = int_lists(vec![Some(vec![Some(2)]), Some(vec![Some(3)]), None]);
        assert_eq!(&result, &expected);

        let result = array_except(&[
            ColumnarValue::Scalar(big.clone()),
            ColumnarValue::Array(column),
        ])?
        .into_array(3)?;
        let expected = int_lists(vec![Some(vec![None]), Some(vec![Some(1), Some(2)]), None]);
        assert_eq!(&result, &expected);

        let result = array_except(&[ColumnarValue::Scalar(big), ColumnarValue::Scalar(small)])?;
        assert!(matches!(result, ColumnarValue::Scalar(_)));
        assert_eq!(
            &result.into_array(1)?,
            &int_lists(vec![Some(vec![Some(2)])])
        );
        Ok(())
    }

    #[test]
    fn test_array_except_sliced_values_and_field() -> Result<()> {
        // Offsets do not start at 0, so hidden values precede the visible ones.
        let field = Arc::new(Field::new("element", DataType::Int32, true).with_metadata(
            std::collections::HashMap::from([("key".into(), "value".into())]),
        ));
        let left: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&field),
            OffsetBuffer::new(vec![1, 4, 6].into()),
            Arc::new(Int32Array::from(vec![99, 1, 2, 1, 3, 3, 99])),
            None,
        )?);
        let right: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            OffsetBuffer::new(vec![2, 3, 4].into()),
            Arc::new(Int32Array::from(vec![1, 3, 2, 3, 1])),
            None,
        )?);
        let result = array_except(&[ColumnarValue::Array(left), ColumnarValue::Array(right)])?
            .into_array(2)?;
        let expected: ArrayRef = Arc::new(ListArray::try_new(
            field,
            OffsetBuffer::new(vec![0, 1, 1].into()),
            Arc::new(Int32Array::from(vec![1])),
            None,
        )?);
        assert_eq!(&result, &expected);

        // Sliced ListArray (non-zero array offset) on both sides.
        let left = int_lists(vec![
            Some(vec![Some(9)]),
            Some(vec![Some(1), Some(2), Some(3)]),
            Some(vec![Some(4), Some(4)]),
        ])
        .slice(1, 2);
        let right = int_lists(vec![
            Some(vec![Some(1), Some(3), Some(4)]),
            Some(vec![Some(2)]),
            Some(vec![]),
        ])
        .slice(1, 2);
        let result = array_except(&[ColumnarValue::Array(left), ColumnarValue::Array(right)])?
            .into_array(2)?;
        let expected = int_lists(vec![Some(vec![Some(1), Some(3)]), Some(vec![Some(4)])]);
        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_except_strings() -> Result<()> {
        let field = Arc::new(Field::new_list_field(DataType::Utf8, true));
        let left: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&field),
            OffsetBuffer::new(vec![0, 4].into()),
            Arc::new(StringArray::from(vec![
                Some("a"),
                Some("b"),
                None,
                Some("a"),
            ])),
            None,
        )?);
        let right: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(&field),
            OffsetBuffer::new(vec![0, 1].into()),
            Arc::new(StringArray::from(vec![Some("b")])),
            None,
        )?);
        let result = array_except(&[ColumnarValue::Array(left), ColumnarValue::Array(right)])?
            .into_array(1)?;
        let expected: ArrayRef = Arc::new(ListArray::try_new(
            field,
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(StringArray::from(vec![Some("a"), None])),
            None,
        )?);
        assert_eq!(&result, &expected);
        Ok(())
    }

    macro_rules! test_array_except_float {
        (
            $name:ident,
            $arrow_type:ty,
            $array_type:ty,
            $float_type:ty,
            $nan_bits:expr,
            $signaling_nan_bits:expr
        ) => {
            #[test]
            fn $name() -> Result<()> {
                let non_canonical_nan = <$float_type>::from_bits($nan_bits);
                let signaling_nan = <$float_type>::from_bits($signaling_nan_bits);
                let left: ArrayRef =
                    Arc::new(ListArray::from_iter_primitive::<$arrow_type, _, _>(vec![
                        Some(vec![
                            Some(-0.0),
                            Some(0.0),
                            Some(non_canonical_nan),
                            Some(<$float_type>::NAN),
                            Some(-<$float_type>::NAN),
                            Some(1.0),
                            Some(1.0),
                        ]),
                        Some(vec![Some(non_canonical_nan), Some(2.0)]),
                        Some(vec![
                            Some(<$float_type>::NAN),
                            Some(-<$float_type>::NAN),
                            Some(0.0),
                            Some(-0.0),
                            Some(3.0),
                        ]),
                        Some(vec![Some(<$float_type>::NAN), Some(4.0)]),
                        Some(vec![Some(non_canonical_nan), Some(5.0)]),
                        Some(vec![None, Some(non_canonical_nan), Some(6.0)]),
                        Some(vec![None, None, Some(non_canonical_nan)]),
                    ]));
                let right: ArrayRef =
                    Arc::new(ListArray::from_iter_primitive::<$arrow_type, _, _>(vec![
                        Some(vec![Some(0.0)]),
                        Some(vec![Some(<$float_type>::NAN)]),
                        Some(vec![Some(non_canonical_nan), Some(-0.0)]),
                        Some(vec![Some(-non_canonical_nan)]),
                        Some(vec![Some(signaling_nan)]),
                        Some(vec![None]),
                        Some(vec![]),
                    ]));
                let result = array_except(&[
                    ColumnarValue::Array(Arc::clone(&left)),
                    ColumnarValue::Array(Arc::clone(&right)),
                ])?
                .into_array(7)?;
                let sliced = array_except(&[
                    ColumnarValue::Array(left.slice(1, 4)),
                    ColumnarValue::Array(right.slice(1, 4)),
                ])?
                .into_array(4)?;
                assert_eq!(&sliced, &result.slice(1, 4));
                let list = downcast_any!(&result, ListArray)?;
                let values = downcast_any!(list.values(), $array_type)?;
                assert_eq!(list.value_offsets(), &[0, 3, 4, 6, 7, 8, 10, 12]);
                assert_eq!(values.null_count(), 1);
                assert_eq!(values.value(0).to_bits(), (-0.0 as $float_type).to_bits());
                assert_eq!(values.value(1).to_bits(), <$float_type>::NAN.to_bits());
                assert_eq!(values.value(2), 1.0);
                assert_eq!(values.value(3), 2.0);
                assert_eq!(values.value(4).to_bits(), (0.0 as $float_type).to_bits());
                assert_eq!(values.value(5), 3.0);
                assert_eq!(values.value(6), 4.0);
                assert_eq!(values.value(7), 5.0);
                assert_eq!(values.value(8).to_bits(), <$float_type>::NAN.to_bits());
                assert_eq!(values.value(9), 6.0);
                assert!(values.is_null(10));
                assert_eq!(values.value(11).to_bits(), <$float_type>::NAN.to_bits());
                Ok(())
            }
        };
    }

    test_array_except_float!(
        test_array_except_f32,
        Float32Type,
        Float32Array,
        f32,
        0x7fc0_0001,
        0x7f80_0001
    );
    test_array_except_float!(
        test_array_except_f64,
        Float64Type,
        Float64Array,
        f64,
        0x7ff8_0000_0000_0001,
        0x7ff0_0000_0000_0001
    );

    #[test]
    fn test_array_except_invalid_arguments() -> Result<()> {
        let ints = int_lists(vec![Some(vec![Some(1)]), Some(vec![])]);
        let strings: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(DataType::Utf8, true)),
            OffsetBuffer::new(vec![0, 1, 1].into()),
            Arc::new(StringArray::from(vec!["a"])),
            None,
        )?);
        assert!(array_except(&[]).is_err());
        assert!(array_except(&[ColumnarValue::Array(Arc::clone(&ints))]).is_err());
        assert!(
            array_except(&[
                ColumnarValue::Scalar(ScalarValue::from(1)),
                ColumnarValue::Scalar(ScalarValue::from(1)),
            ])
            .is_err()
        );
        assert!(
            array_except(&[
                ColumnarValue::Array(Arc::clone(&ints)),
                ColumnarValue::Array(strings),
            ])
            .is_err()
        );
        assert!(
            array_except(&[
                ColumnarValue::Array(Arc::clone(&ints)),
                ColumnarValue::Array(ints.slice(0, 1)),
            ])
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_array_contains_nulls_and_slices() -> Result<()> {
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(99)]),
            Some(vec![Some(1), Some(2)]),
            Some(vec![Some(1), Some(2)]),
            Some(vec![None, Some(2)]),
            Some(vec![Some(2), None]),
            Some(vec![Some(1), None]),
            Some(vec![]),
            None,
            Some(vec![Some(1)]),
            Some(vec![None]),
            Some(vec![]),
        ]);
        let values = Int32Array::from(vec![
            Some(99),
            Some(2),
            Some(3),
            Some(2),
            Some(2),
            Some(3),
            Some(1),
            Some(1),
            None,
            Some(1),
            None,
        ]);
        for (offset, len) in [(0, 11), (1, 10), (2, 0)] {
            let result = array_contains(&[
                ColumnarValue::Array(Arc::new(lists.slice(offset, len))),
                ColumnarValue::Array(Arc::new(values.slice(offset, len))),
            ])?
            .into_array(len)?;
            let expected = BooleanArray::from(vec![
                Some(true),
                Some(true),
                Some(false),
                Some(true),
                Some(true),
                None,
                Some(false),
                None,
                None,
                None,
                None,
            ]);
            let expected: ArrayRef = Arc::new(expected.slice(offset, len));
            assert_eq!(&result, &expected);
        }
        Ok(())
    }

    #[test]
    fn test_array_contains_large_scalar_list() -> Result<()> {
        let list = ScalarValue::List(Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            [Some((0..10_000).map(Some))],
        )));
        for len in [0, 10_000] {
            let result = array_contains(&[
                ColumnarValue::Scalar(list.clone()),
                ColumnarValue::Array(Arc::new(Int32Array::from(vec![0; len]))),
            ])?
            .into_array(len)?;
            let expected: ArrayRef = Arc::new(BooleanArray::from(vec![true; len]));
            assert_eq!(&result, &expected);
        }
        Ok(())
    }

    #[test]
    fn test_array_contains_scalars() -> Result<()> {
        let list = ScalarValue::List(ScalarValue::new_list(
            &[ScalarValue::from("a"), ScalarValue::Utf8(None)],
            &DataType::Utf8,
            true,
        ));
        let result = array_contains(&[
            ColumnarValue::Scalar(list.clone()),
            ColumnarValue::Array(Arc::new(StringArray::from(vec![
                Some("a"),
                Some("b"),
                None,
            ]))),
        ])?
        .into_array(3)?;
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), None, None]));
        assert_eq!(&result, &expected);

        for (value, expected) in [
            (ScalarValue::from("a"), Some(true)),
            (ScalarValue::from("b"), None),
            (ScalarValue::Utf8(None), None),
        ] {
            let result = array_contains(&[
                ColumnarValue::Scalar(list.clone()),
                ColumnarValue::Scalar(value),
            ])?;
            assert!(
                matches!(result, ColumnarValue::Scalar(ScalarValue::Boolean(value))
                if value == expected)
            );
        }

        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
            Some(vec![Some(2)]),
            Some(vec![]),
            None,
        ]);
        let result = array_contains(&[
            ColumnarValue::Array(Arc::new(lists)),
            ColumnarValue::Scalar(ScalarValue::from(1)),
        ])?
        .into_array(4)?;
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            Some(false),
            None,
        ]));
        assert_eq!(&result, &expected);

        let null_list = ScalarValue::List(Arc::new(ListArray::new_null(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            1,
        )));
        assert!(matches!(
            array_contains(&[
                ColumnarValue::Scalar(null_list),
                ColumnarValue::Scalar(ScalarValue::from(1)),
            ])?,
            ColumnarValue::Scalar(ScalarValue::Boolean(None))
        ));
        Ok(())
    }

    macro_rules! test_array_contains_float {
        ($name:ident, $type:ty, $array:ty, $nan:expr) => {
            #[test]
            fn $name() -> Result<()> {
                let nan = $nan;
                let lists = ListArray::from_iter_primitive::<$type, _, _>(vec![
                    Some(vec![Some(nan)]),
                    Some(vec![Some(-0.0)]),
                    Some(vec![Some(0.0)]),
                    Some(vec![Some(nan), None]),
                    Some(vec![Some(nan)]),
                    Some(vec![None, Some(nan)]),
                ]);
                let values = <$array>::from(vec![-nan, 0.0, -0.0, 1.0, 1.0, -nan]);
                let result = array_contains(&[
                    ColumnarValue::Array(Arc::new(lists)),
                    ColumnarValue::Array(Arc::new(values)),
                ])?
                .into_array(6)?;
                let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(true),
                    Some(true),
                    None,
                    Some(false),
                    Some(true),
                ]));
                assert_eq!(&result, &expected);
                Ok(())
            }
        };
    }

    test_array_contains_float!(
        test_array_contains_float32,
        Float32Type,
        Float32Array,
        f32::from_bits(0x7fc00001)
    );
    test_array_contains_float!(
        test_array_contains_float64,
        Float64Type,
        Float64Array,
        f64::from_bits(0x7ff8000000000001)
    );

    #[test]
    fn test_array_contains_invalid_arguments() -> Result<()> {
        assert!(array_contains(&[]).is_err());
        assert!(
            array_contains(&[
                ColumnarValue::Scalar(ScalarValue::from(1)),
                ColumnarValue::Scalar(ScalarValue::from(1)),
            ])
            .is_err()
        );
        let lists = ColumnarValue::Array(Arc::new(
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)])]),
        ));
        assert!(
            array_contains(&[lists.clone(), ColumnarValue::Scalar(ScalarValue::from("a")),])
                .is_err()
        );
        assert!(
            array_contains(&[
                lists,
                ColumnarValue::Array(Arc::new(Int32Array::from(vec![1, 2]))),
            ])
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_arrays_overlap_nulls_and_slices() -> Result<()> {
        let cases = vec![
            (
                Some(vec![Some(1), Some(2)]),
                Some(vec![Some(2), Some(3)]),
                Some(true),
            ),
            (Some(vec![Some(1)]), Some(vec![Some(2)]), Some(false)),
            (
                Some(vec![None, Some(2)]),
                Some(vec![Some(2), None]),
                Some(true),
            ),
            (
                Some(vec![Some(2), None]),
                Some(vec![None, Some(2)]),
                Some(true),
            ),
            (Some(vec![None, Some(1)]), Some(vec![Some(2)]), None),
            (Some(vec![Some(1)]), Some(vec![None, Some(2)]), None),
            (Some(vec![None]), Some(vec![None]), None),
            (Some(vec![]), Some(vec![None]), Some(false)),
            (Some(vec![None]), Some(vec![]), Some(false)),
            (Some(vec![]), Some(vec![]), Some(false)),
            (None, Some(vec![Some(1)]), None),
            (Some(vec![Some(1)]), None, None),
            (None, None, None),
            (
                Some(vec![Some(1), Some(1), Some(2)]),
                Some(vec![Some(2), Some(2)]),
                Some(true),
            ),
        ];
        let left: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            cases.iter().map(|(left, ..)| left.clone()),
        ));
        let right: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            cases.iter().map(|(_, right, _)| right.clone()),
        ));
        let expected: ArrayRef = Arc::new(BooleanArray::from_iter(
            cases.iter().map(|(_, _, expected)| *expected),
        ));
        for (left, right) in [(left.clone(), right.clone()), (right, left)] {
            let result = arrays_overlap(&[
                ColumnarValue::Array(left.clone()),
                ColumnarValue::Array(right.clone()),
            ])?
            .into_array(cases.len())?;
            assert_eq!(&result, &expected);
            let result = arrays_overlap(&[
                ColumnarValue::Array(left.slice(2, 10)),
                ColumnarValue::Array(right.slice(2, 10)),
            ])?
            .into_array(10)?;
            assert_eq!(&result, &expected.slice(2, 10));
        }
        Ok(())
    }

    #[test]
    fn test_arrays_overlap_scalars_and_empty_batches() -> Result<()> {
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1)]),
            Some(vec![Some(2), None]),
            Some(vec![]),
            None,
        ]));
        let scalar = ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list(
            &[ScalarValue::Int32(Some(2))],
            &DataType::Int32,
            true,
        )));
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(false),
            Some(true),
            Some(false),
            None,
        ]));
        for args in [
            [ColumnarValue::Array(lists.clone()), scalar.clone()],
            [scalar.clone(), ColumnarValue::Array(lists.clone())],
        ] {
            assert_eq!(&arrays_overlap(&args)?.into_array(4)?, &expected);
        }
        assert!(matches!(
            arrays_overlap(&[scalar.clone(), scalar.clone()])?,
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        ));
        let null = ColumnarValue::Scalar(ScalarValue::List(Arc::new(ListArray::new_null(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            1,
        ))));
        assert!(matches!(
            arrays_overlap(&[scalar.clone(), null])?,
            ColumnarValue::Scalar(ScalarValue::Boolean(None))
        ));
        let strings = ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list(
            &[ScalarValue::Utf8(None), ScalarValue::from("spark")],
            &DataType::Utf8,
            true,
        )));
        assert!(matches!(
            arrays_overlap(&[strings.clone(), strings])?,
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))
        ));
        for args in [
            [scalar.clone(), ColumnarValue::Array(lists.slice(0, 0))],
            [ColumnarValue::Array(lists.slice(0, 0)), scalar],
        ] {
            assert!(arrays_overlap(&args)?.into_array(0)?.is_empty());
        }
        Ok(())
    }

    #[test]
    fn test_arrays_overlap_floats() -> Result<()> {
        macro_rules! check {
            ($type:ty, $nan:expr, $other_nan:expr, $infinity:expr) => {{
                let left: ArrayRef = Arc::new(ListArray::from_iter_primitive::<$type, _, _>([
                    Some(vec![Some($nan)]),
                    Some(vec![Some(-0.0)]),
                    Some(vec![Some(0.0)]),
                    Some(vec![Some($infinity)]),
                    Some(vec![Some(-$infinity)]),
                    Some(vec![Some($nan), None]),
                    Some(vec![Some($nan)]),
                    Some(vec![None, Some($nan)]),
                ]));
                let right: ArrayRef = Arc::new(ListArray::from_iter_primitive::<$type, _, _>([
                    Some(vec![Some($other_nan)]),
                    Some(vec![Some(0.0)]),
                    Some(vec![Some(-0.0)]),
                    Some(vec![Some($infinity)]),
                    Some(vec![Some($infinity)]),
                    Some(vec![Some(1.0)]),
                    Some(vec![Some(1.0)]),
                    Some(vec![Some($other_nan)]),
                ]));
                let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
                    Some(true),
                    Some(false),
                    Some(false),
                    Some(true),
                    Some(false),
                    None,
                    Some(false),
                    Some(true),
                ]));
                let result =
                    arrays_overlap(&[ColumnarValue::Array(left), ColumnarValue::Array(right)])?
                        .into_array(8)?;
                assert_eq!(&result, &expected);
            }};
        }
        check!(
            Float32Type,
            f32::NAN,
            f32::from_bits(0xff80_0001),
            f32::INFINITY
        );
        check!(
            Float64Type,
            f64::NAN,
            f64::from_bits(0xfff0_0000_0000_0001),
            f64::INFINITY
        );
        Ok(())
    }

    #[test]
    fn test_arrays_overlap_invalid_arguments() -> Result<()> {
        assert!(arrays_overlap(&[]).is_err());
        let ints = ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list(
            &[ScalarValue::Int32(Some(1))],
            &DataType::Int32,
            true,
        )));
        let strings = ColumnarValue::Scalar(ScalarValue::List(ScalarValue::new_list(
            &[ScalarValue::from("1")],
            &DataType::Utf8,
            true,
        )));
        assert!(arrays_overlap(std::slice::from_ref(&ints)).is_err());
        assert!(arrays_overlap(&[ints.clone(), strings]).is_err());
        assert!(
            arrays_overlap(&[
                ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
                ints.clone()
            ])
            .is_err()
        );
        let one = ints.to_array(1)?;
        let two = ints.to_array(2)?;
        assert!(arrays_overlap(&[ColumnarValue::Array(one), ColumnarValue::Array(two)]).is_err());
        Ok(())
    }

    #[test]
    fn test_array_reverse_int() -> Result<()> {
        let input: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None, Some(3)]),
            Some(vec![Some(4), Some(5)]),
            Some(vec![]),
            None,
        ]));

        let result = array_reverse(&[ColumnarValue::Array(input)])?.into_array(4)?;
        let expected: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(3), None, Some(1)]),
            Some(vec![Some(5), Some(4)]),
            Some(vec![]),
            None,
        ]));

        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_reverse_scalar() -> Result<()> {
        let input = ScalarValue::List(ScalarValue::new_list(
            &[
                ScalarValue::from(1),
                ScalarValue::from(2),
                ScalarValue::from(3),
            ],
            &DataType::Int32,
            true,
        ));

        let result = array_reverse(&[ColumnarValue::Scalar(input)])?.into_array(1)?;
        let expected = ScalarValue::List(ScalarValue::new_list(
            &[
                ScalarValue::from(3),
                ScalarValue::from(2),
                ScalarValue::from(1),
            ],
            &DataType::Int32,
            true,
        ))
        .to_array()?;

        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_flatten_int() -> std::result::Result<(), Box<dyn Error>> {
        let inner = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            Some(vec![Some(3)]),
            Some(vec![]),
            Some(vec![Some(4), Some(5)]),
            Some(vec![Some(6)]),
            None,
        ]);
        let inner: ArrayRef = Arc::new(inner);
        let input: ArrayRef = Arc::new(ListArray::try_new(
            Arc::new(Field::new_list_field(inner.data_type().clone(), true)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 2, 4, 6, 6, 6])),
            inner,
            Some(NullBuffer::from(vec![true, true, true, true, false])),
        )?);

        let result = array_flatten(&[ColumnarValue::Array(input)])?.into_array(5)?;

        let expected = vec![
            Some(vec![Some(1), None, Some(3)]),
            Some(vec![Some(4), Some(5)]),
            None,
            Some(vec![]),
            None,
        ];
        let expected: ArrayRef =
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(expected));

        assert_eq!(&result, &expected);
        Ok(())
    }

    #[test]
    fn test_array_position_nulls_and_slices() -> Result<()> {
        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(708)]),
            Some(vec![Some(312), Some(773), Some(708), Some(708)]),
            Some(vec![None, Some(2), None, Some(2)]),
            Some(vec![Some(1), Some(2)]),
            Some(vec![]),
            None,
            Some(vec![Some(1), None]),
            Some(vec![None]),
        ]);
        let values = Int32Array::from(vec![
            Some(708),
            Some(708),
            Some(2),
            Some(3),
            Some(1),
            Some(1),
            None,
            Some(1),
        ]);
        let expected = Int64Array::from(vec![
            Some(1),
            Some(3),
            Some(2),
            Some(0),
            Some(0),
            None,
            None,
            Some(0),
        ]);
        for (offset, len) in [(0, 8), (1, 7), (2, 0)] {
            let result = array_position(&[
                ColumnarValue::Array(Arc::new(lists.slice(offset, len))),
                ColumnarValue::Array(Arc::new(values.slice(offset, len))),
            ])?
            .into_array(len)?;
            let expected: ArrayRef = Arc::new(expected.slice(offset, len));
            assert_eq!(&result, &expected);
        }
        Ok(())
    }

    #[test]
    fn test_array_position_scalars() -> Result<()> {
        let list = ScalarValue::List(ScalarValue::new_list(
            &[
                ScalarValue::from("a"),
                ScalarValue::Utf8(None),
                ScalarValue::from("b"),
            ],
            &DataType::Utf8,
            true,
        ));
        let result = array_position(&[
            ColumnarValue::Scalar(list.clone()),
            ColumnarValue::Array(Arc::new(StringArray::from(vec![
                Some("b"),
                Some("c"),
                None,
            ]))),
        ])?
        .into_array(3)?;
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), Some(0), None]));
        assert_eq!(&result, &expected);

        for (value, expected) in [
            (ScalarValue::from("a"), Some(1)),
            (ScalarValue::from("c"), Some(0)),
            (ScalarValue::Utf8(None), None),
        ] {
            let result = array_position(&[
                ColumnarValue::Scalar(list.clone()),
                ColumnarValue::Scalar(value),
            ])?;
            assert!(
                matches!(result, ColumnarValue::Scalar(ScalarValue::Int64(value))
                if value == expected)
            );
        }

        let lists = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1)]),
            Some(vec![Some(2), Some(1)]),
            Some(vec![]),
            None,
        ]);
        let result = array_position(&[
            ColumnarValue::Array(Arc::new(lists)),
            ColumnarValue::Scalar(ScalarValue::from(1)),
        ])?
        .into_array(4)?;
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), Some(0), None]));
        assert_eq!(&result, &expected);

        let null_list = ScalarValue::List(Arc::new(ListArray::new_null(
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            1,
        )));
        assert!(matches!(
            array_position(&[
                ColumnarValue::Scalar(null_list),
                ColumnarValue::Scalar(ScalarValue::from(1)),
            ])?,
            ColumnarValue::Scalar(ScalarValue::Int64(None))
        ));
        Ok(())
    }

    #[test]
    fn test_array_position_null_type_list() -> Result<()> {
        let result = array_position(&[
            ColumnarValue::Array(Arc::new(NullArray::new(2))),
            ColumnarValue::Array(Arc::new(Int32Array::from(vec![1, 2]))),
        ])?
        .into_array(2)?;
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![None, None]));
        assert_eq!(&result, &expected);
        Ok(())
    }

    macro_rules! test_array_position_float {
        ($name:ident, $type:ty, $array:ty, $nan:expr, $canonical_nan:expr) => {
            #[test]
            fn $name() -> Result<()> {
                let nan = $nan;
                let lists = ListArray::from_iter_primitive::<$type, _, _>(vec![
                    Some(vec![Some(1.0), Some(-0.0)]),
                    Some(vec![Some(0.0), Some(1.0)]),
                    Some(vec![None, Some(1.0), Some(nan)]),
                    Some(vec![Some(nan), None]),
                    Some(vec![Some(nan)]),
                ]);
                let values = <$array>::from(vec![0.0, -0.0, -nan, 1.0, $canonical_nan]);
                let result = array_position(&[
                    ColumnarValue::Array(Arc::new(lists)),
                    ColumnarValue::Array(Arc::new(values)),
                ])?
                .into_array(5)?;
                let expected: ArrayRef = Arc::new(Int64Array::from(vec![2, 1, 3, 0, 1]));
                assert_eq!(&result, &expected);
                Ok(())
            }
        };
    }

    test_array_position_float!(
        test_array_position_float32,
        Float32Type,
        Float32Array,
        f32::from_bits(0x7fc00001),
        f32::NAN
    );
    test_array_position_float!(
        test_array_position_float64,
        Float64Type,
        Float64Array,
        f64::from_bits(0x7ff8000000000001),
        f64::NAN
    );

    #[test]
    fn test_array_position_invalid_arguments() -> Result<()> {
        assert!(array_position(&[]).is_err());
        assert!(
            array_position(&[
                ColumnarValue::Scalar(ScalarValue::from(1)),
                ColumnarValue::Scalar(ScalarValue::from(1)),
            ])
            .is_err()
        );
        let lists = ColumnarValue::Array(Arc::new(
            ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(vec![Some(1)])]),
        ));
        assert!(
            array_position(&[lists.clone(), ColumnarValue::Scalar(ScalarValue::from("a"))])
                .is_err()
        );
        assert!(
            array_position(&[
                lists,
                ColumnarValue::Array(Arc::new(Int32Array::from(vec![1, 2]))),
            ])
            .is_err()
        );
        Ok(())
    }
}
