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
    hash::{Hash, Hasher},
    sync::Arc,
};

use arrow::{
    array::*,
    compute::{SortOptions, take},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    common::{
        Result, ScalarValue,
        tree_node::{Transformed, TreeNode},
    },
    logical_expr::ColumnarValue,
    physical_expr::{
        PhysicalExpr, PhysicalExprRef,
        expressions::{Column, Literal},
    },
};
use datafusion_ext_commons::{df_execution_err, df_unimplemented_err};
use once_cell::sync::OnceCell;

/// expression to get value of a key in map array.
#[derive(Debug)]
pub struct GetMapValueExpr {
    arg: PhysicalExprRef,
    key: PhysicalExprRef,
    key_projection: OnceCell<Option<KeyProjection>>,
}

#[derive(Debug)]
struct KeyProjection {
    columns: Vec<usize>,
    expr: PhysicalExprRef,
}

impl KeyProjection {
    fn try_new(key: &PhysicalExprRef) -> Option<Self> {
        let mut columns = Vec::new();
        let mut known_inputs = true;
        let expr = key
            .clone()
            .transform_up(|expr| {
                if let Some(col) = expr.downcast_ref::<Column>() {
                    let index = columns
                        .iter()
                        .position(|i| *i == col.index())
                        .unwrap_or_else(|| {
                            columns.push(col.index());
                            columns.len() - 1
                        });
                    if index != col.index() {
                        return Ok(Transformed::yes(
                            Arc::new(Column::new(col.name(), index)) as PhysicalExprRef
                        ));
                    }
                } else if expr.children().is_empty() && !expr.is::<Literal>() {
                    // A custom leaf may read the batch without exposing a Column child.
                    known_inputs = false;
                }
                Ok(Transformed::no(expr))
            })
            // A custom expression may support evaluation but decline rebinding.
            .ok()?
            .data;
        known_inputs.then_some(Self { columns, expr })
    }
}

impl GetMapValueExpr {
    pub fn new(arg: PhysicalExprRef, key: ScalarValue) -> Self {
        Self::with_key_expr(arg, Arc::new(Literal::new(key)))
    }

    pub fn with_key_expr(arg: PhysicalExprRef, key: PhysicalExprRef) -> Self {
        Self {
            arg,
            key,
            key_projection: OnceCell::new(),
        }
    }

    pub fn is_dynamic(&self) -> bool {
        !self.key.is::<Literal>()
    }

    pub fn arg(&self) -> &PhysicalExprRef {
        &self.arg
    }

    fn evaluate_key(&self, batch: &RecordBatch, map: &MapArray) -> Result<ColumnarValue> {
        if !self.is_dynamic() || self.key.is::<Column>() {
            return self.key.evaluate(batch);
        }
        // Keep one bound evaluator across batches. Only its inputs need to be copied
        // when Spark's null-map guard selects a subset of rows.
        let projection = self
            .key_projection
            .get_or_init(|| KeyProjection::try_new(&self.key));
        let projected;
        let (key, key_batch) = if let Some(projection) = projection {
            projected = batch.project(&projection.columns)?;
            (&projection.expr, &projected)
        } else {
            (&self.key, batch)
        };
        match map.nulls().filter(|nulls| nulls.null_count() > 0) {
            Some(nulls) => {
                key.evaluate_selection(key_batch, &BooleanArray::new(nulls.inner().clone(), None))
            }
            None => key.evaluate(key_batch),
        }
    }
}

impl Hash for GetMapValueExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.arg.hash(state);
        self.key.hash(state);
    }
}

impl PartialEq for GetMapValueExpr {
    fn eq(&self, other: &Self) -> bool {
        self.arg.eq(&other.arg) && self.key.eq(&other.key)
    }
}

impl Eq for GetMapValueExpr {}

impl std::fmt::Display for GetMapValueExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "({}).[{}]", self.arg, self.key)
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

        let key = self.evaluate_key(batch, map)?;
        let (keys, key_stride) = match key {
            ColumnarValue::Scalar(key) if key.is_null() => return Ok(null_result()),
            ColumnarValue::Scalar(key) => (key.to_array()?, 0),
            ColumnarValue::Array(keys) => (keys, 1),
        };
        let compare = make_comparator(map.keys(), &keys, SortOptions::default())?;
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
        vec![&self.arg, &self.key]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        let [arg, key] = children.try_into().map_err(|_| {
            datafusion::common::DataFusionError::Internal("Map lookup requires two children".into())
        })?;
        Ok(Arc::new(Self::with_key_expr(arg, key)))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "fmt_sql not used")
    }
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
        datatypes::{DataType, Field, ToByteSlice},
        record_batch::RecordBatch,
    };
    use datafusion::{
        assert_batches_eq,
        common::ScalarValue,
        logical_expr::{ColumnarValue, Operator},
        physical_plan::{
            PhysicalExpr,
            expressions::{BinaryExpr, CastExpr, Column, Literal},
        },
    };

    use super::{GetMapValueExpr, map_rows};
    use crate::spark_partition_id::SparkPartitionIdExpr;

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
        let lookup = GetMapValueExpr::with_key_expr(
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
        let lookup =
            GetMapValueExpr::with_key_expr(map_expr.clone(), Arc::new(Column::new("key", 0)));
        assert_eq!(
            lookup.evaluate(&batch)?.into_array(4)?.as_ref(),
            &StringArray::from(vec![None, Some("first"), None, None])
        );
        let literal_key = GetMapValueExpr::new(map_expr, ScalarValue::from(1));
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
    fn scalar_null_map_skips_key_on_every_row() -> datafusion::common::Result<()> {
        let mut builder = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        builder.append(false)?;
        let batch = RecordBatch::try_from_iter(vec![(
            "key",
            Arc::new(StringArray::from(vec!["error", "error"])) as ArrayRef,
        )])?;
        let lookup = GetMapValueExpr::with_key_expr(
            Arc::new(Literal::new(ScalarValue::Map(Arc::new(builder.finish())))),
            Arc::new(CastExpr::new(
                Arc::new(Column::new("key", 0)),
                DataType::Int32,
                None,
            )),
        );
        let values = lookup.evaluate(&batch)?.into_array(2)?;
        assert_eq!(values.len(), 2);
        assert_eq!(values.null_count(), 2);
        Ok(())
    }

    #[test]
    fn null_map_skips_fallible_key() -> datafusion::common::Result<()> {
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
            (
                "key",
                Arc::new(StringArray::from(vec!["1", "illegal"])) as ArrayRef,
            ),
        ])?;
        let lookup = GetMapValueExpr::with_key_expr(
            Arc::new(Column::new("map", 0)),
            Arc::new(CastExpr::new(
                Arc::new(Column::new("key", 1)),
                DataType::Int32,
                None,
            )),
        );
        let expected = StringArray::from(vec![Some("found"), None]);
        assert_eq!(lookup.evaluate(&batch)?.into_array(2)?.as_ref(), &expected);
        let null_key =
            GetMapValueExpr::new(Arc::new(Column::new("map", 0)), ScalarValue::Int32(None));
        assert_eq!(null_key.evaluate(&batch)?.into_array(2)?.null_count(), 2);
        Ok(())
    }

    #[test]
    fn computed_keys_project_only_their_inputs() -> datafusion::common::Result<()> {
        fn projected_columns(lookup: &GetMapValueExpr) -> Option<&[usize]> {
            lookup
                .key_projection
                .get()?
                .as_ref()
                .map(|p| p.columns.as_slice())
        }
        let mut builder = MapBuilder::new(None, Int32Builder::new(), StringBuilder::new());
        for (id, value, valid) in [(8, "eight", true), (0, "hidden", false), (9, "nine", true)] {
            builder.keys().append_value(id);
            builder.values().append_value(value);
            builder.append(valid)?;
        }
        let batch = RecordBatch::try_from_iter(vec![
            (
                "offset",
                Arc::new(Int32Array::from(vec![3, 0, 4])) as ArrayRef,
            ),
            ("map", Arc::new(builder.finish()) as ArrayRef),
            (
                "base",
                Arc::new(StringArray::from(vec!["2", "invalid", "1"])) as ArrayRef,
            ),
        ])?;
        let base = Arc::new(CastExpr::new(
            Arc::new(Column::new("base", 2)),
            DataType::Int32,
            None,
        ));
        let offset = Arc::new(Column::new("offset", 0));
        let sum = Arc::new(BinaryExpr::new(base, Operator::Plus, offset.clone()));
        let lookup = GetMapValueExpr::with_key_expr(
            Arc::new(Column::new("map", 1)),
            Arc::new(BinaryExpr::new(sum, Operator::Plus, offset)),
        );
        let expected = StringArray::from(vec![Some("eight"), None, Some("nine")]);
        assert_eq!(lookup.evaluate(&batch)?.into_array(3)?.as_ref(), &expected);
        assert_eq!(projected_columns(&lookup), Some([2, 0].as_slice()));
        assert_eq!(
            lookup.evaluate(&batch.slice(2, 1))?.into_array(1)?.as_ref(),
            &expected.slice(2, 1)
        );

        let constant = Arc::new(CastExpr::new(
            Arc::new(Literal::new(ScalarValue::from("8"))),
            DataType::Int32,
            None,
        ));
        let lookup = GetMapValueExpr::with_key_expr(Arc::new(Column::new("map", 1)), constant);
        assert_eq!(
            lookup.evaluate(&batch)?.into_array(3)?.as_ref(),
            &StringArray::from(vec![Some("eight"), None, None])
        );
        assert_eq!(projected_columns(&lookup), Some([].as_slice()));

        let opaque = GetMapValueExpr::with_key_expr(
            Arc::new(Column::new("map", 1)),
            Arc::new(SparkPartitionIdExpr::new(8)),
        );
        assert_eq!(
            opaque.evaluate(&batch)?.into_array(3)?.as_ref(),
            &StringArray::from(vec![Some("eight"), None, None])
        );
        assert!(matches!(opaque.key_projection.get(), Some(None)));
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
            ScalarValue::from(7_i32),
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
            ScalarValue::from("e"),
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
