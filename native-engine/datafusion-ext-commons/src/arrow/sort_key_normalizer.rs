// Licensed to the Apache Software Foundation (ASF) under one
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

use std::{borrow::Cow, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, ArrowPrimitiveType, DictionaryArray, FixedSizeListArray, Float16Array,
        Float32Array, Float64Array, GenericListArray, GenericListViewArray, MapArray,
        OffsetSizeTrait, PrimitiveArray, StructArray,
    },
    buffer::ScalarBuffer,
    datatypes::{DataType, Float16Type},
    downcast_dictionary_array,
};
use datafusion::common::Result;

use crate::downcast_any;

type F16 = <Float16Type as ArrowPrimitiveType>::Native;

/// Returns true if `data_type` is a floating-point type or recursively contains
/// one.
pub fn contains_floating_point(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float16 | DataType::Float32 | DataType::Float64 => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => contains_floating_point(field.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| contains_floating_point(field.data_type())),
        DataType::Dictionary(_, value_type) => contains_floating_point(value_type),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, field)| contains_floating_point(field.data_type())),
        _ => false,
    }
}

/// Normalizes `-0.0` to `+0.0` and all `NaN` bit patterns to canonical positive
/// quiet `NaN` across scalar and nested floating-point columns so that
/// `arrow::row::RowConverter` produces Spark SQL ordering semantics:
/// `-Infinity < finite negatives < -0.0 == +0.0 < finite positives < +Infinity < all NaNs`.
///
/// Returns the input slice borrowed when no column needs normalization. When
/// normalization is needed, unchanged columns retain their existing `Arc`s.
pub fn normalize_sort_columns(columns: &[ArrayRef]) -> Result<Cow<'_, [ArrayRef]>> {
    let mut normalized_columns: Option<Vec<ArrayRef>> = None;
    for (index, column) in columns.iter().enumerate() {
        let normalized = normalize_sort_array(column)?;
        if let Some(columns) = &mut normalized_columns {
            columns.push(normalized);
        } else if !Arc::ptr_eq(&normalized, column) {
            let mut normalized_columns_vec = Vec::with_capacity(columns.len());
            normalized_columns_vec.extend(columns[..index].iter().cloned());
            normalized_columns_vec.push(normalized);
            normalized_columns = Some(normalized_columns_vec);
        }
    }

    Ok(match normalized_columns {
        Some(columns) => Cow::Owned(columns),
        None => Cow::Borrowed(columns),
    })
}

/// Normalizes floating-point values in a single sort-key column (scalar or
/// nested).
pub fn normalize_sort_array(array: &ArrayRef) -> Result<ArrayRef> {
    if !contains_floating_point(array.data_type()) {
        return Ok(Arc::clone(array));
    }

    match array.data_type() {
        DataType::Float16 => normalize_f16_array(array),
        DataType::Float32 => normalize_f32_array(array),
        DataType::Float64 => normalize_f64_array(array),
        DataType::List(_) => normalize_list_array::<i32>(array),
        DataType::LargeList(_) => normalize_list_array::<i64>(array),
        DataType::ListView(_) => normalize_list_view_array::<i32>(array),
        DataType::LargeListView(_) => normalize_list_view_array::<i64>(array),
        DataType::FixedSizeList(field, size) => {
            let list = downcast_any!(array, FixedSizeListArray)?;
            let new_values = normalize_sort_array(list.values())?;
            if Arc::ptr_eq(&new_values, list.values()) {
                return Ok(Arc::clone(array));
            }
            Ok(Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                new_values,
                list.nulls().cloned(),
                list.len(),
            )?))
        }
        DataType::Struct(fields) => {
            let struct_array = downcast_any!(array, StructArray)?;
            let mut changed = false;
            let mut new_columns = Vec::with_capacity(struct_array.num_columns());
            for col in struct_array.columns() {
                let normalized = normalize_sort_array(col)?;
                if !Arc::ptr_eq(&normalized, col) {
                    changed = true;
                }
                new_columns.push(normalized);
            }
            if !changed {
                return Ok(Arc::clone(array));
            }
            Ok(Arc::new(StructArray::try_new(
                fields.clone(),
                new_columns,
                struct_array.nulls().cloned(),
            )?))
        }
        DataType::Map(field, ordered) => {
            let map = downcast_any!(array, MapArray)?;
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let new_entries = normalize_sort_array(&entries)?;
            if Arc::ptr_eq(&new_entries, &entries) {
                return Ok(Arc::clone(array));
            }
            let new_entries = downcast_any!(&new_entries, StructArray)?.clone();
            Ok(Arc::new(MapArray::try_new(
                Arc::clone(field),
                map.offsets().clone(),
                new_entries,
                map.nulls().cloned(),
                *ordered,
            )?))
        }
        DataType::Dictionary(_, _) => {
            let dict = array.as_ref();
            downcast_dictionary_array!(
                dict => {
                    let values = dict.values();
                    let new_values = normalize_sort_array(values)?;
                    if Arc::ptr_eq(&new_values, values) {
                        return Ok(Arc::clone(array));
                    }
                    let rebuilt: DictionaryArray<_> = dict.with_values(new_values);
                    Ok(Arc::new(rebuilt))
                },
                _ => Ok(Arc::clone(array)),
            )
        }
        _ => Ok(Arc::clone(array)),
    }
}

fn normalize_list_array<O: OffsetSizeTrait>(array: &ArrayRef) -> Result<ArrayRef> {
    let list = downcast_any!(array, GenericListArray<O>)?;
    let new_values = normalize_sort_array(list.values())?;
    if Arc::ptr_eq(&new_values, list.values()) {
        return Ok(Arc::clone(array));
    }
    let field = match list.data_type() {
        DataType::List(field) | DataType::LargeList(field) => Arc::clone(field),
        _ => unreachable!("expected List or LargeList"),
    };
    Ok(Arc::new(GenericListArray::<O>::try_new(
        field,
        list.offsets().clone(),
        new_values,
        list.nulls().cloned(),
    )?))
}

fn normalize_list_view_array<O: OffsetSizeTrait>(array: &ArrayRef) -> Result<ArrayRef> {
    let list = downcast_any!(array, GenericListViewArray<O>)?;
    let new_values = normalize_sort_array(list.values())?;
    if Arc::ptr_eq(&new_values, list.values()) {
        return Ok(Arc::clone(array));
    }
    let field = match list.data_type() {
        DataType::ListView(field) | DataType::LargeListView(field) => Arc::clone(field),
        _ => unreachable!("expected ListView or LargeListView"),
    };
    Ok(Arc::new(GenericListViewArray::<O>::try_new(
        field,
        list.offsets().clone(),
        list.sizes().clone(),
        new_values,
        list.nulls().cloned(),
    )?))
}

#[inline]
fn normalize_f16(v: F16) -> F16 {
    if v.is_nan() {
        F16::NAN
    } else if v.to_bits() == F16::NEG_ZERO.to_bits() {
        F16::ZERO
    } else {
        v
    }
}

#[inline]
fn normalize_f32(v: f32) -> f32 {
    if v.is_nan() {
        f32::NAN
    } else if v.to_bits() == (-0.0f32).to_bits() {
        0.0f32
    } else {
        v
    }
}

#[inline]
fn normalize_f64(v: f64) -> f64 {
    if v.is_nan() {
        f64::NAN
    } else if v.to_bits() == (-0.0f64).to_bits() {
        0.0f64
    } else {
        v
    }
}

fn normalize_f16_array(array: &ArrayRef) -> Result<ArrayRef> {
    let f16_array = downcast_any!(array, Float16Array)?;
    let neg_zero_bits = F16::NEG_ZERO.to_bits();
    let canonical_nan_bits = F16::NAN.to_bits();
    let values = f16_array.values();
    if values
        .iter()
        .all(|v| v.to_bits() != neg_zero_bits && (!v.is_nan() || v.to_bits() == canonical_nan_bits))
    {
        return Ok(Arc::clone(array));
    }
    let normalized = ScalarBuffer::from_iter(values.iter().map(|&v| normalize_f16(v)));
    Ok(Arc::new(PrimitiveArray::<Float16Type>::new(
        normalized,
        f16_array.nulls().cloned(),
    )))
}

fn normalize_f32_array(array: &ArrayRef) -> Result<ArrayRef> {
    let f32_array = downcast_any!(array, Float32Array)?;
    let neg_zero_bits = (-0.0f32).to_bits();
    let canonical_nan_bits = f32::NAN.to_bits();
    let values = f32_array.values();
    if values
        .iter()
        .all(|v| v.to_bits() != neg_zero_bits && (!v.is_nan() || v.to_bits() == canonical_nan_bits))
    {
        return Ok(Arc::clone(array));
    }
    let normalized = ScalarBuffer::from_iter(values.iter().map(|&v| normalize_f32(v)));
    Ok(Arc::new(Float32Array::new(
        normalized,
        f32_array.nulls().cloned(),
    )))
}

fn normalize_f64_array(array: &ArrayRef) -> Result<ArrayRef> {
    let f64_array = downcast_any!(array, Float64Array)?;
    let neg_zero_bits = (-0.0f64).to_bits();
    let canonical_nan_bits = f64::NAN.to_bits();
    let values = f64_array.values();
    if values
        .iter()
        .all(|v| v.to_bits() != neg_zero_bits && (!v.is_nan() || v.to_bits() == canonical_nan_bits))
    {
        return Ok(Arc::clone(array));
    }
    let normalized = ScalarBuffer::from_iter(values.iter().map(|&v| normalize_f64(v)));
    Ok(Arc::new(Float64Array::new(
        normalized,
        f64_array.nulls().cloned(),
    )))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::{
        array::{
            Array, ArrayRef, DictionaryArray, FixedSizeListArray, Float16Array, Float32Array,
            Float64Array, Int32Array, LargeListArray, ListArray, MapArray, StructArray,
        },
        buffer::{NullBuffer, OffsetBuffer},
        compute::SortOptions,
        datatypes::{DataType, Field, Fields, Float32Type, Float64Type, Int32Type},
        row::{RowConverter, SortField},
    };

    use super::*;

    #[test]
    fn test_fast_path_avoids_allocation_when_clean() -> Result<()> {
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(2)]));
        assert!(Arc::ptr_eq(&normalize_sort_array(&ints)?, &ints));

        let clean_f64: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(f64::NEG_INFINITY),
            Some(-1.0),
            Some(0.0),
            Some(1.0),
            Some(f64::INFINITY),
            Some(f64::NAN),
            None,
        ]));
        assert!(Arc::ptr_eq(&normalize_sort_array(&clean_f64)?, &clean_f64));

        let clean_f32: ArrayRef =
            Arc::new(Float32Array::from(vec![Some(0.0f32), Some(f32::NAN), None]));
        assert!(Arc::ptr_eq(&normalize_sort_array(&clean_f32)?, &clean_f32));

        let columns = vec![
            Arc::clone(&ints),
            Arc::clone(&clean_f64),
            Arc::clone(&clean_f32),
        ];
        let normalized = normalize_sort_columns(&columns)?;
        assert!(matches!(normalized, Cow::Borrowed(_)));
        for (original, normalized) in columns.iter().zip(normalized.iter()) {
            assert!(Arc::ptr_eq(original, normalized));
        }

        let negative_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let dirty_f64: ArrayRef =
            Arc::new(Float64Array::from(vec![Some(-0.0), Some(negative_nan)]));
        let columns = vec![Arc::clone(&ints), Arc::clone(&clean_f64), dirty_f64];
        let normalized = normalize_sort_columns(&columns)?;
        assert!(matches!(normalized, Cow::Owned(_)));
        assert!(Arc::ptr_eq(&columns[0], &normalized[0]));
        assert!(Arc::ptr_eq(&columns[1], &normalized[1]));
        let normalized_f64 = downcast_any!(&normalized[2], Float64Array)?;
        assert_eq!(normalized_f64.value(0).to_bits(), 0.0f64.to_bits());
        assert_eq!(normalized_f64.value(1).to_bits(), f64::NAN.to_bits());
        Ok(())
    }

    #[test]
    fn test_normalizes_f16_f32_f64_and_preserves_slices_and_nulls() -> Result<()> {
        let neg_nan_f64 = f64::from_bits(0xfff8_0000_0000_0000);
        let alt_nan_f64 = f64::from_bits(0x7ff8_0000_0000_0001);
        let raw_f64: ArrayRef = Arc::new(
            Float64Array::from(vec![
                Some(99.0),
                Some(-0.0),
                None,
                Some(neg_nan_f64),
                Some(alt_nan_f64),
            ])
            .slice(1, 4),
        );
        let norm_f64 = normalize_sort_array(&raw_f64)?;
        let arr = downcast_any!(&norm_f64, Float64Array)?;
        assert_eq!(arr.len(), 4);
        assert_eq!(arr.value(0).to_bits(), 0.0f64.to_bits());
        assert!(arr.is_null(1));
        assert_eq!(arr.value(2).to_bits(), f64::NAN.to_bits());
        assert_eq!(arr.value(3).to_bits(), f64::NAN.to_bits());

        let neg_nan_f32 = f32::from_bits(0xffc0_0000);
        let raw_f32: ArrayRef = Arc::new(
            Float32Array::from(vec![Some(1.0f32), Some(-0.0f32), None, Some(neg_nan_f32)])
                .slice(1, 3),
        );
        let norm_f32 = normalize_sort_array(&raw_f32)?;
        let arr = downcast_any!(&norm_f32, Float32Array)?;
        assert_eq!(arr.len(), 3);
        assert_eq!(arr.value(0).to_bits(), 0.0f32.to_bits());
        assert!(arr.is_null(1));
        assert_eq!(arr.value(2).to_bits(), f32::NAN.to_bits());

        let neg_nan_f16 = F16::from_bits(0xfe00);
        let raw_f16: ArrayRef = Arc::new(Float16Array::from(vec![
            Some(F16::NEG_ZERO),
            None,
            Some(neg_nan_f16),
        ]));
        let norm_f16 = normalize_sort_array(&raw_f16)?;
        let arr = downcast_any!(&norm_f16, Float16Array)?;
        assert_eq!(arr.value(0).to_bits(), F16::ZERO.to_bits());
        assert!(arr.is_null(1));
        assert_eq!(arr.value(2).to_bits(), F16::NAN.to_bits());
        Ok(())
    }

    #[test]
    fn test_normalizes_nested_list_struct_map_dictionary() -> Result<()> {
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);

        // Sliced List<Float64>
        let list: ArrayRef = Arc::new(
            ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
                Some(vec![Some(1.0)]),
                Some(vec![Some(-0.0), None, Some(neg_nan)]),
                None,
            ])
            .slice(1, 2),
        );
        let norm_list = normalize_sort_array(&list)?;
        let norm_list = downcast_any!(&norm_list, ListArray)?;
        assert_eq!(norm_list.len(), 2);
        assert!(norm_list.is_null(1));
        let row0 = norm_list.value(0);
        let row0 = downcast_any!(&row0, Float64Array)?;
        assert_eq!(row0.value(0).to_bits(), 0.0f64.to_bits());
        assert!(row0.is_null(1));
        assert_eq!(row0.value(2).to_bits(), f64::NAN.to_bits());

        // LargeList<Float32>
        let large_list: ArrayRef =
            Arc::new(LargeListArray::from_iter_primitive::<Float32Type, _, _>(
                vec![Some(vec![Some(-0.0f32), Some(f32::from_bits(0xffc0_0001))])],
            ));
        let norm_large = normalize_sort_array(&large_list)?;
        let norm_large = downcast_any!(&norm_large, LargeListArray)?;
        let row0 = norm_large.value(0);
        let row0 = downcast_any!(&row0, Float32Array)?;
        assert_eq!(row0.value(0).to_bits(), 0.0f32.to_bits());
        assert_eq!(row0.value(1).to_bits(), f32::NAN.to_bits());

        // Sliced FixedSizeList<Float64>
        let fsl_values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0, -0.0, neg_nan]));
        let fsl_field = Arc::new(Field::new_list_field(DataType::Float64, false));
        let fsl: ArrayRef = Arc::new(FixedSizeListArray::try_new(fsl_field, 2, fsl_values, None)?);
        let sliced_fsl = fsl.slice(1, 1);
        let norm_fsl = normalize_sort_array(&sliced_fsl)?;
        let norm_fsl = downcast_any!(&norm_fsl, FixedSizeListArray)?;
        assert_eq!(norm_fsl.len(), 1);
        let row0 = norm_fsl.value(0);
        let row0 = downcast_any!(&row0, Float64Array)?;
        assert_eq!(row0.value(0).to_bits(), 0.0f64.to_bits());
        assert_eq!(row0.value(1).to_bits(), f64::NAN.to_bits());

        // Sliced Struct<id: Int32, d: Float64>
        let fields = Fields::from(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("d", DataType::Float64, true),
        ]);
        let struct_arr: ArrayRef = Arc::new(
            StructArray::try_new(
                fields,
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3])),
                    Arc::new(Float64Array::from(vec![
                        Some(1.0),
                        Some(-0.0),
                        Some(neg_nan),
                    ])),
                ],
                Some(NullBuffer::from(vec![true, true, false])),
            )?
            .slice(1, 2),
        );
        let norm_struct = normalize_sort_array(&struct_arr)?;
        let norm_struct = downcast_any!(&norm_struct, StructArray)?;
        assert_eq!(norm_struct.len(), 2);
        assert!(norm_struct.is_valid(0));
        assert!(norm_struct.is_null(1));
        let d_col = downcast_any!(norm_struct.column(1), Float64Array)?;
        assert_eq!(d_col.value(0).to_bits(), 0.0f64.to_bits());

        // Map<Int32, Float64>
        let entry_fields = Fields::from(vec![
            Field::new("keys", DataType::Int32, false),
            Field::new("values", DataType::Float64, true),
        ]);
        let entries = StructArray::try_new(
            entry_fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![Some(-0.0), Some(neg_nan)])),
            ],
            None,
        )?;
        let map_field = Arc::new(Field::new("entries", DataType::Struct(entry_fields), false));
        let map: ArrayRef = Arc::new(MapArray::try_new(
            map_field,
            OffsetBuffer::new(vec![0, 2].into()),
            entries,
            None,
            false,
        )?);
        let norm_map = normalize_sort_array(&map)?;
        let norm_map = downcast_any!(&norm_map, MapArray)?;
        let vals = downcast_any!(norm_map.values(), Float64Array)?;
        assert_eq!(vals.value(0).to_bits(), 0.0f64.to_bits());
        assert_eq!(vals.value(1).to_bits(), f64::NAN.to_bits());

        // Dictionary<Int32, Float64>
        let dict_values: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, neg_nan]));
        let dict_keys = Int32Array::from(vec![Some(0), Some(1), None]);
        let dict: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
            dict_keys,
            dict_values,
        )?);
        let norm_dict = normalize_sort_array(&dict)?;
        let norm_dict = downcast_any!(&norm_dict, DictionaryArray<Int32Type>)?;
        let vals = downcast_any!(norm_dict.values(), Float64Array)?;
        assert_eq!(vals.value(0).to_bits(), 0.0f64.to_bits());
        assert_eq!(vals.value(1).to_bits(), f64::NAN.to_bits());
        Ok(())
    }

    #[test]
    fn test_row_converter_spark_ordering_after_normalization() -> Result<()> {
        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let col: ArrayRef = Arc::new(Float64Array::from(vec![
            None,
            Some(f64::NEG_INFINITY),
            Some(-1.0),
            Some(-0.0),
            Some(0.0),
            Some(1.0),
            Some(f64::INFINITY),
            Some(neg_nan),
            Some(pos_nan),
        ]));
        let columns = [col];
        let norm = normalize_sort_columns(&columns)?;

        // ASC NULLS FIRST
        let asc = RowConverter::new(vec![SortField::new_with_options(
            DataType::Float64,
            SortOptions {
                descending: false,
                nulls_first: true,
            },
        )])?;
        let rows = asc.convert_columns(&norm)?;
        assert!(rows.row(0) < rows.row(1)); // null < -Inf
        assert!(rows.row(1) < rows.row(2)); // -Inf < -1.0
        assert!(rows.row(2) < rows.row(3)); // -1.0 < -0.0
        assert_eq!(rows.row(3), rows.row(4)); // -0.0 == +0.0
        assert!(rows.row(4) < rows.row(5)); // +0.0 < 1.0
        assert!(rows.row(5) < rows.row(6)); // 1.0 < +Inf
        assert!(rows.row(6) < rows.row(7)); // +Inf < -NaN
        assert_eq!(rows.row(7), rows.row(8)); // -NaN == +NaN

        // DESC NULLS LAST
        let desc = RowConverter::new(vec![SortField::new_with_options(
            DataType::Float64,
            SortOptions {
                descending: true,
                nulls_first: false,
            },
        )])?;
        let rows = desc.convert_columns(&norm)?;
        assert_eq!(rows.row(7), rows.row(8)); // -NaN == +NaN
        assert!(rows.row(7) < rows.row(6)); // NaN comes before +Inf in DESC
        assert!(rows.row(6) < rows.row(5)); // +Inf before 1.0
        assert!(rows.row(5) < rows.row(4)); // 1.0 before +0.0
        assert_eq!(rows.row(4), rows.row(3)); // +0.0 == -0.0
        assert!(rows.row(3) < rows.row(2)); // -0.0 before -1.0
        assert!(rows.row(2) < rows.row(1)); // -1.0 before -Inf
        assert!(rows.row(1) < rows.row(0)); // -Inf before null
        Ok(())
    }
}
