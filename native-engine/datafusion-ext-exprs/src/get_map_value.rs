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

use std::{
    fmt::{Debug, Formatter},
    sync::Arc,
};

use arrow::{
    array::*,
    compute::{SortOptions, take},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    common::{Result, ScalarValue, utils::normalize_float_zero},
    logical_expr::ColumnarValue,
    physical_expr::{
        PhysicalExpr, PhysicalExprRef,
        expressions::{Column, Literal},
    },
};
use datafusion_ext_commons::{df_execution_err, df_unimplemented_err};

/// Looks up a key expression in each row of a map.
#[derive(Debug, Eq, Hash)]
pub struct GetMapValueExpr {
    arg: PhysicalExprRef,
    key_expr: PhysicalExprRef,
}

impl GetMapValueExpr {
    pub fn new(arg: PhysicalExprRef, key_expr: PhysicalExprRef) -> Self {
        Self { arg, key_expr }
    }
}

impl PartialEq for GetMapValueExpr {
    fn eq(&self, other: &Self) -> bool {
        self.arg.eq(&other.arg) && self.key_expr.eq(&other.key_expr)
    }
}

impl std::fmt::Display for GetMapValueExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "({}).[{}]", self.arg, self.key_expr)
    }
}

impl PhysicalExpr for GetMapValueExpr {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        let data_type = self.arg.data_type(input_schema)?;
        get_data_type_field(&data_type).map(|f| f.data_type().clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        // A missing key yields null even if the values field is non-nullable.
        Ok(true)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let maps = self.arg.evaluate(batch)?;
        let (map, map_stride) = map_rows(&maps)?;
        let rows = batch.num_rows();
        let null_result = || ColumnarValue::Array(new_null_array(map.value_type(), rows));
        if rows == 0 || map.null_count() == map.len() {
            return Ok(null_result());
        }

        let key = if let Some(validity) = map.nulls()
            && validity.null_count() > 0
            && !self.key_expr.is::<Column>()
            && !self.key_expr.is::<Literal>()
        {
            // Spark skips the key on null-map rows. Columns and literals already hold their values.
            self.key_expr
                .evaluate_selection(batch, &BooleanArray::from(validity.inner().clone()))?
        } else {
            self.key_expr.evaluate(batch)?
        };
        let (keys, key_stride) = match key {
            ColumnarValue::Scalar(key) if key.is_null() => return Ok(null_result()),
            ColumnarValue::Scalar(key) => (key.to_array()?, 0),
            ColumnarValue::Array(keys) => (keys, 1),
        };
        let compare = make_comparator(
            &normalize_signed_zeros(map.keys())?,
            &normalize_signed_zeros(&keys)?,
            SortOptions::default(),
        )?;
        let offsets = map.value_offsets();
        let indices = UInt32Array::from_iter((0..rows).map(|row| {
            let map_row = row * map_stride;
            let key_row = row * key_stride;
            if map.is_null(map_row) || keys.is_null(key_row) {
                return None;
            }
            (offsets[map_row]..offsets[map_row + 1])
                .find(|&entry| compare(entry as usize, key_row).is_eq())
                .map(|entry| entry as u32)
        }));
        Ok(ColumnarValue::Array(take(map.values(), &indices, None)?))
    }

    fn children(&self) -> Vec<&PhysicalExprRef> {
        vec![&self.arg, &self.key_expr]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        let [arg, key] = children.try_into().map_err(|_| {
            datafusion::common::DataFusionError::Internal("Map lookup requires two children".into())
        })?;
        Ok(Arc::new(Self::new(arg, key)))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "fmt_sql not used")
    }
}

/// Arrow orders signed zeros separately, including inside array and struct keys.
fn normalize_signed_zeros(array: &ArrayRef) -> Result<ArrayRef> {
    let ty = array.data_type();
    if !ty.is_nested() && !matches!(ty, DataType::Dictionary(..) | DataType::RunEndEncoded(..)) {
        return Ok(normalize_float_zero(array));
    }
    let data = array.to_data();
    let mut changed = None;
    for (i, child) in data.child_data().iter().enumerate() {
        let original = make_array(child.clone());
        let normalized = normalize_signed_zeros(&original)?;
        if !Arc::ptr_eq(&original, &normalized) {
            changed.get_or_insert_with(|| data.child_data().to_vec())[i] = normalized.to_data();
        }
    }
    let Some(children) = changed else {
        return Ok(Arc::clone(array));
    };
    Ok(make_array(
        data.into_builder().child_data(children).build()?,
    ))
}

/// A scalar map is already a one-row Arrow array. Reuse its offsets for every lookup.
fn map_rows(value: &ColumnarValue) -> Result<(&MapArray, usize)> {
    match value {
        ColumnarValue::Scalar(ScalarValue::Map(map)) => Some((map.as_ref(), 0)),
        ColumnarValue::Array(array) => array.as_map_opt().map(|map| (map, 1)),
        _ => None,
    }
    .ok_or_else(|| {
        datafusion::common::exec_datafusion_err!(
            "Expected a map for lookup, got {}",
            value.data_type()
        )
    })
}

fn get_data_type_field(data_type: &DataType) -> Result<Field> {
    match data_type {
        DataType::Map(field, _) => {
            if let DataType::Struct(fields) = field.data_type() {
                Ok(fields[1].as_ref().clone()) // values field
            } else {
                df_unimplemented_err!("Map field only support Struct")
            }
        }
        _ => df_execution_err!("The expression to get map value is only valid for `Map` types"),
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow::{
        array::*,
        buffer::Buffer,
        compute::CastOptions,
        datatypes::{DataType, Field, Float64Type, ToByteSlice},
        record_batch::RecordBatch,
    };
    use datafusion::{
        assert_batches_eq,
        common::ScalarValue,
        logical_expr::ColumnarValue,
        physical_plan::{
            PhysicalExpr,
            expressions::{CastExpr, Column, Literal},
        },
    };

    use super::{GetMapValueExpr, map_rows};

    #[test]
    fn null_maps_skip_failing_keys_in_a_mixed_batch() -> datafusion::common::Result<()> {
        let mut maps = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        for valid in [false, true, false, true, true] {
            if valid {
                maps.keys().append_value(1);
                maps.values().append_value("hit");
            }
            maps.append(valid)?;
        }
        let batch = RecordBatch::try_from_iter(vec![
            ("map", Arc::new(maps.finish()) as ArrayRef),
            (
                "key",
                Arc::new(StringArray::from(vec!["bad", "1", "bad", "2", "bad"])) as ArrayRef,
            ),
        ])?;
        let lookup = GetMapValueExpr::new(
            Arc::new(Column::new("map", 0)),
            Arc::new(CastExpr::new(
                Arc::new(Column::new("key", 1)),
                DataType::Int32,
                Some(CastOptions {
                    safe: false,
                    ..Default::default()
                }),
            )),
        );
        let slice = batch.slice(1, 3);
        assert_eq!(
            lookup.evaluate(&slice)?.into_array(3)?.as_ref(),
            &StringArray::from(vec![Some("hit"), None, None])
        );
        assert_eq!(
            lookup
                .evaluate(&batch.slice(0, 1))?
                .into_array(1)?
                .null_count(),
            1
        );
        assert!(lookup.evaluate(&batch).is_err());
        Ok(())
    }

    #[test]
    fn signed_zero_and_nan_match_in_float_keys() -> datafusion::common::Result<()> {
        let mut maps = MapBuilder::new(None, Float32Builder::new(), StringBuilder::new());
        for (key, value) in [(-0.0, "zero"), (f32::from_bits(0xffc0_0001), "nan")] {
            maps.keys().append_value(key);
            maps.values().append_value(value);
        }
        maps.append(true)?;
        let map = Arc::new(Literal::new(ScalarValue::Map(Arc::new(maps.finish()))));
        let keys = Float32Array::from(vec![0.0, f32::NAN, 1.0]);
        let batch = RecordBatch::try_from_iter(vec![("key", Arc::new(keys) as ArrayRef)])?;
        let lookup = GetMapValueExpr::new(map.clone(), Arc::new(Column::new("key", 0)));
        assert_eq!(
            lookup.evaluate(&batch)?.into_array(3)?.as_ref(),
            &StringArray::from(vec![Some("zero"), Some("nan"), None])
        );
        let literal = GetMapValueExpr::new(map, Arc::new(Literal::new(0.0_f32.into())));
        assert_eq!(
            literal.evaluate(&batch)?.into_array(3)?.as_ref(),
            &StringArray::from(vec!["zero"; 3])
        );
        Ok(())
    }

    #[test]
    fn signed_zero_matches_inside_list_keys() -> datafusion::common::Result<()> {
        let mut maps = MapBuilder::new(
            None,
            ListBuilder::new(Float64Builder::new()),
            StringBuilder::new(),
        );
        maps.keys().values().append_value(0.0);
        maps.keys().append(true);
        maps.values().append_value("hit");
        maps.append(true)?;
        let map = Arc::new(Literal::new(ScalarValue::Map(Arc::new(maps.finish()))));
        let keys = ListArray::from_iter_primitive::<Float64Type, _, _>([
            Some(vec![Some(1.0)]),
            Some(vec![Some(-0.0)]),
            Some(vec![None]),
        ]);
        let batch =
            RecordBatch::try_from_iter(vec![("key", Arc::new(keys) as ArrayRef)])?.slice(1, 2);
        let lookup = GetMapValueExpr::new(map, Arc::new(Column::new("key", 0)));
        assert_eq!(
            lookup.evaluate(&batch)?.into_array(2)?.as_ref(),
            &StringArray::from(vec![Some("hit"), None])
        );
        Ok(())
    }

    #[test]
    fn dynamic_string_lookup() -> datafusion::common::Result<()> {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for entries in [
            Some(vec![
                ("a", Some("one")),
                ("b", Some("two")),
                ("a", Some("last")),
            ]),
            Some(vec![("a", Some("three")), ("b", Some("four"))]),
            Some(vec![("a", None)]),
            Some(vec![("a", Some("value"))]),
            Some(vec![]),
            Some(vec![("other", Some("value"))]),
            None,
        ] {
            let valid = entries.is_some();
            for (key, value) in entries.into_iter().flatten() {
                builder.keys().append_value(key);
                builder.values().append_option(value);
            }
            builder.append(valid)?;
        }
        let keys = StringArray::from(vec![
            Some("a"),
            Some("b"),
            Some("a"),
            None,
            Some("a"),
            Some("a"),
            Some("a"),
        ]);
        let batch = RecordBatch::try_from_iter(vec![
            ("map", Arc::new(builder.finish()) as ArrayRef),
            ("key", Arc::new(keys) as ArrayRef),
        ])?;
        let lookup = GetMapValueExpr::new(
            Arc::new(Column::new("map", 0)),
            Arc::new(Column::new("key", 1)),
        );
        let expected = StringArray::from(vec![
            Some("one"),
            Some("four"),
            None,
            None,
            None,
            None,
            None,
        ]);
        assert_eq!(lookup.evaluate(&batch)?.into_array(7)?.as_ref(), &expected);
        let sliced = batch.slice(1, 3);
        assert_eq!(
            lookup.evaluate(&sliced)?.into_array(3)?.as_ref(),
            &expected.slice(1, 3)
        );
        assert!(
            lookup
                .evaluate(&batch.slice(0, 0))?
                .into_array(0)?
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn scalar_map_reuses_entries_across_lookup_rows() -> datafusion::common::Result<()> {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        for (key, value) in [(1, Some("first")), (1, Some("second")), (2, None)] {
            builder.keys().append_value(key);
            builder.values().append_option(value);
        }
        builder.append(true)?;
        let literal_map = Arc::new(builder.finish());
        let scalar = ScalarValue::Map(literal_map.clone());
        let maps = ColumnarValue::Scalar(scalar.clone());
        let (borrowed, stride) = map_rows(&maps)?;
        assert!(std::ptr::eq(borrowed, literal_map.as_ref()));
        assert_eq!(stride, 0);

        let batch = RecordBatch::try_from_iter(vec![(
            "key",
            Arc::new(Int32Array::from(vec![Some(2), Some(1), None, Some(9)])) as ArrayRef,
        )])?;
        let map_expr = Arc::new(Literal::new(scalar));
        let lookup = GetMapValueExpr::new(map_expr.clone(), Arc::new(Column::new("key", 0)));
        assert_eq!(
            lookup.evaluate(&batch)?.into_array(4)?.as_ref(),
            &StringArray::from(vec![None, Some("first"), None, None])
        );
        let literal_key = GetMapValueExpr::new(map_expr, Arc::new(Literal::new(1.into())));
        assert_eq!(
            literal_key.evaluate(&batch)?.into_array(4)?.as_ref(),
            &StringArray::from(vec!["first"; 4])
        );
        assert!(
            lookup
                .evaluate(&batch.slice(0, 0))?
                .into_array(0)?
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn null_map_hides_entries_with_matching_keys() -> datafusion::common::Result<()> {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        builder.keys().append_value(1);
        builder.values().append_value("found");
        builder.append(true)?;
        // Arrow permits a null map to have a non-empty physical range.
        builder.keys().append_value(1);
        builder.values().append_value("hidden");
        builder.append(false)?;
        let batch = RecordBatch::try_from_iter(vec![
            ("map", Arc::new(builder.finish()) as ArrayRef),
            ("key", Arc::new(Int32Array::from(vec![1, 1])) as ArrayRef),
        ])?;
        let map = Arc::new(Column::new("map", 0));
        let lookup = GetMapValueExpr::new(map.clone(), Arc::new(Column::new("key", 1)));
        let expected = StringArray::from(vec![Some("found"), None]);
        assert_eq!(lookup.evaluate(&batch)?.into_array(2)?.as_ref(), &expected);
        let null_key = GetMapValueExpr::new(map, Arc::new(Literal::new(ScalarValue::Int32(None))));
        assert_eq!(null_key.evaluate(&batch)?.into_array(2)?.null_count(), 2);
        Ok(())
    }

    #[test]
    fn test_map_1() -> Result<(), Box<dyn std::error::Error>> {
        // Construct key and values
        let key_data = ArrayData::builder(DataType::Int32)
            .len(8)
            .add_buffer(Buffer::from_slice_ref(
                [0, 1, 2, 3, 4, 5, 6, 7].to_byte_slice(),
            ))
            .build()?;
        let value_data = ArrayData::builder(DataType::UInt32)
            .len(8)
            .add_buffer(Buffer::from_slice_ref(
                [0u32, 10, 20, 0, 40, 0, 60, 70].to_byte_slice(),
            ))
            .null_bit_buffer(Some(Buffer::from_slice_ref([0b11010110])))
            .build()?;

        let entry_offsets = Buffer::from_slice_ref([0, 3, 6, 8].to_byte_slice());

        let keys_field = Arc::new(Field::new("keys", DataType::Int32, false));
        let values_field = Arc::new(Field::new("values", DataType::UInt32, true));
        let entry_struct = StructArray::from(vec![
            (keys_field.clone(), make_array(key_data)),
            (values_field.clone(), make_array(value_data.clone())),
        ]);

        // Construct a map array from the above two
        let map_data_type = DataType::Map(
            Arc::new(Field::new(
                "entries",
                entry_struct.data_type().clone(),
                false,
            )),
            false,
        );

        let map_data = ArrayData::builder(map_data_type)
            .len(3)
            .add_buffer(entry_offsets)
            .add_child_data(entry_struct.into_data())
            .build()?;
        let map_array: ArrayRef = Arc::new(MapArray::from(map_data));
        let input_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("test col", map_array, true)])?;
        let get_indexed = Arc::new(GetMapValueExpr::new(
            Arc::new(Column::new("test col", 0)),
            Arc::new(Literal::new(7_i32.into())),
        ));
        let output_array = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        let output_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("test col", output_array, true)])?;
        let expected = [
            "+----------+",
            "| test col |",
            "+----------+",
            "|          |",
            "|          |",
            "| 70       |",
            "+----------+",
        ];
        assert_batches_eq!(expected, &[output_batch]);

        // test with sliced batch
        let input_batch = input_batch.slice(2, 1);
        let output_array = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        let output_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("test col", output_array, true)])?;
        let expected = [
            "+----------+",
            "| test col |",
            "+----------+",
            "| 70       |",
            "+----------+",
        ];
        assert_batches_eq!(expected, &[output_batch]);
        Ok(())
    }

    #[test]
    fn test_map_2() -> Result<(), Box<dyn std::error::Error>> {
        let keys = vec!["a", "b", "c", "d", "e", "f", "g", "h"];
        let values_data = UInt32Array::from(vec![0u32, 10, 20, 30, 40, 50, 60, 70]);

        // Construct a buffer for value offsets, for the nested array:
        //  [[a, b, c], [d, e, f], [g, h]]
        let entry_offsets = [0, 3, 6, 8];

        let map_array: ArrayRef = Arc::new(MapArray::new_from_strings(
            keys.clone().into_iter(),
            &values_data,
            &entry_offsets,
        )?);
        let input_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("test col", map_array, true)])?;
        let get_indexed = Arc::new(GetMapValueExpr::new(
            Arc::new(Column::new("test col", 0)),
            Arc::new(Literal::new("e".into())),
        ));
        let output_array = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        let output_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("test col", output_array, true)])?;

        let expected = [
            "+----------+",
            "| test col |",
            "+----------+",
            "|          |",
            "| 40       |",
            "|          |",
            "+----------+",
        ];
        assert_batches_eq!(expected, &[output_batch]);

        // test with sliced batch
        let input_batch = input_batch.slice(1, 2);
        let output_array = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        let output_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("test col", output_array, true)])?;
        let expected = [
            "+----------+",
            "| test col |",
            "+----------+",
            "| 40       |",
            "|          |",
            "+----------+",
        ];
        assert_batches_eq!(expected, &[output_batch]);
        Ok(())
    }
}
