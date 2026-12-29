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
    any::Any,
    convert::TryInto,
    fmt::{Debug, Formatter},
    hash::Hash,
    sync::Arc,
};

use arrow::{array::*, buffer::NullBuffer, compute::*, datatypes::*, record_batch::RecordBatch};
use datafusion::{
    common::{
        Result, ScalarValue,
        cast::{as_list_array, as_struct_array},
    },
    logical_expr::ColumnarValue,
    physical_expr::{PhysicalExpr, PhysicalExprRef},
};
use datafusion_ext_commons::df_execution_err;

/// expression to get a field of a list array.
#[derive(Debug, Eq, Hash)]
pub struct GetIndexedFieldExpr {
    arg: PhysicalExprRef,
    key: ScalarValue,
}

impl GetIndexedFieldExpr {
    /// Create new get field expression
    pub fn new(arg: PhysicalExprRef, key: ScalarValue) -> Self {
        Self { arg, key }
    }

    /// Get the input key
    pub fn key(&self) -> &ScalarValue {
        &self.key
    }

    /// Get the input expression
    pub fn arg(&self) -> &PhysicalExprRef {
        &self.arg
    }
}

impl std::fmt::Display for GetIndexedFieldExpr {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "({}).[{}]", self.arg, self.key)
    }
}

impl PhysicalExpr for GetIndexedFieldExpr {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        let data_type = self.arg.data_type(input_schema)?;
        let field = get_indexed_field(&data_type, &self.key)?;
        Ok(field.data_type().clone())
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        let data_type = self.arg.data_type(input_schema)?;
        let nullable = self.arg.nullable(input_schema)?;
        let field = get_indexed_field(&data_type, &self.key)?;
        Ok(nullable || field.is_nullable())
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let array_value = self.arg.evaluate(batch)?;
        let array_is_scalar = matches!(array_value, ColumnarValue::Scalar(_));
        let array = array_value.into_array(1)?;

        match (array.data_type(), &self.key) {
            (DataType::List(_) | DataType::Struct(_), _) if self.key.is_null() => {
                let scalar_null: ScalarValue = array.data_type().try_into()?;
                Ok(ColumnarValue::Scalar(scalar_null))
            }
            (DataType::List(lst), &ScalarValue::Int64(Some(idx))) => {
                let as_list_array = as_list_array(&array)?;

                if idx < 1 || as_list_array.is_empty() {
                    let scalar_null: ScalarValue = lst.data_type().try_into()?;
                    return Ok(ColumnarValue::Scalar(scalar_null));
                }

                let list_len = as_list_array.len();
                let mut take_indices_builder = Int32Builder::with_capacity(list_len);
                for (i, array) in as_list_array.iter().enumerate() {
                    match array {
                        Some(array) if idx <= array.len() as i64 => {
                            let base_offset = as_list_array.value_offsets()[i];
                            let take_offset = base_offset + idx as i32 - 1;
                            take_indices_builder.append_value(take_offset);
                        }
                        _ => take_indices_builder.append_null(),
                    }
                }
                let taken = take(
                    &as_list_array.values(),
                    &take_indices_builder.finish(),
                    None,
                )?;
                if array_is_scalar {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &taken, 0,
                    )?));
                }
                Ok(ColumnarValue::Array(taken))
            }
            (DataType::List(item), ScalarValue::Int32(Some(k)))
                if matches!(item.data_type(), DataType::Struct(_)) =>
            {
                let item_field = array_struct_item_field(item, &self.key)?;
                let list = as_list_array(&array)?;
                let structs = as_struct_array(list.values())?;
                let child = structs.column(*k as usize);
                let values = match structs.nulls() {
                    Some(nulls) if nulls.null_count() > 0 => {
                        nullif(child, &BooleanArray::new(!nulls.inner(), None))?
                    }
                    _ => child.clone(),
                };
                let fields = ListArray::try_new(
                    item_field,
                    list.offsets().clone(),
                    values,
                    list.nulls().cloned(),
                )?;
                if array_is_scalar {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &fields, 0,
                    )?));
                }
                Ok(ColumnarValue::Array(Arc::new(fields)))
            }
            (DataType::Struct(_), ScalarValue::Int32(Some(k))) => {
                let as_struct_array = as_struct_array(&array)?;
                let child = as_struct_array.column(*k as usize);
                let taken = if as_struct_array.null_count() == 0 {
                    child.clone()
                } else {
                    let nulls = NullBuffer::union(as_struct_array.nulls(), child.nulls());
                    make_array(child.to_data().into_builder().nulls(nulls).build()?)
                };
                if array_is_scalar {
                    return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &taken, 0,
                    )?));
                }
                Ok(ColumnarValue::Array(taken))
            }
            (dt, key) => {
                let key_dt = key.data_type();
                df_execution_err!("unsupported data types for GetIndexedField: ({dt}, {key_dt})")
            }
        }
    }

    fn children(&self) -> Vec<&PhysicalExprRef> {
        vec![&self.arg]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        Ok(Arc::new(GetIndexedFieldExpr::new(
            children[0].clone(),
            self.key.clone(),
        )))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "fmt_sql not used")
    }
}

impl PartialEq for GetIndexedFieldExpr {
    fn eq(&self, other: &Self) -> bool {
        self.arg.eq(&other.arg) && self.key == other.key
    }
}

fn get_indexed_field(data_type: &DataType, key: &ScalarValue) -> Result<Arc<Field>> {
    match (data_type, key) {
        (DataType::List(lt), ScalarValue::Int64(Some(i))) => Ok(Arc::new(Field::new(
            i.to_string(),
            lt.data_type().clone(),
            true,
        ))),
        (DataType::List(item), ScalarValue::Int32(Some(k)))
            if matches!(item.data_type(), DataType::Struct(_)) =>
        {
            Ok(Arc::new(Field::new(
                k.to_string(),
                DataType::List(array_struct_item_field(item, key)?),
                false,
            )))
        }
        (DataType::Struct(fields), ScalarValue::Int32(Some(k))) => {
            let field: Option<&Arc<Field>> = fields.get(*k as usize);
            match field {
                None => df_execution_err!("Field {k} not found in struct"),
                Some(f) => Ok(f.clone()),
            }
        }
        (dt, key) => {
            let key_dt = key.data_type();
            df_execution_err!("unsupported data types for GetIndexedField: ({dt}, {key_dt})")
        }
    }
}

fn array_struct_item_field(item: &Field, key: &ScalarValue) -> Result<FieldRef> {
    let field = get_indexed_field(item.data_type(), key)?;
    Ok(Arc::new(Field::new_list_field(
        field.data_type().clone(),
        item.is_nullable() || field.is_nullable(),
    )))
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow::{
        array::*,
        buffer::{NullBuffer, OffsetBuffer},
        datatypes::*,
        record_batch::RecordBatch,
    };
    use datafusion::{
        assert_batches_eq,
        logical_expr::ColumnarValue,
        physical_plan::{
            PhysicalExpr,
            expressions::{Column, Literal},
        },
        scalar::ScalarValue,
    };

    use super::GetIndexedFieldExpr;

    #[test]
    fn test_list() -> Result<(), Box<dyn std::error::Error>> {
        let array: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(100), Some(101), Some(102)]),
            Some(vec![Some(200), Some(201)]),
            None,
            Some(vec![Some(300)]),
            Some(vec![Some(400), Some(401), None, Some(403)]),
        ]));
        let input_batch = RecordBatch::try_from_iter_with_nullable(vec![("cccccc1", array, true)])?;

        let get_indexed = Arc::new(GetIndexedFieldExpr::new(
            Arc::new(Column::new("cccccc1", 0)),
            ScalarValue::from(2_i64),
        ));
        let output_array = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        let output_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("cccccc1", output_array, true)])?;

        let expected = [
            "+---------+",
            "| cccccc1 |",
            "+---------+",
            "| 101     |",
            "| 201     |",
            "|         |",
            "|         |",
            "| 401     |",
            "+---------+",
        ];
        assert_batches_eq!(expected, &[output_batch]);

        // test with sliced batch
        let input_batch = input_batch.slice(1, 3);
        let output_array = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        let output_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("cccccc1", output_array, true)])?;
        let expected = [
            "+---------+",
            "| cccccc1 |",
            "+---------+",
            "| 201     |",
            "|         |",
            "|         |",
            "+---------+",
        ];
        assert_batches_eq!(expected, &[output_batch]);
        Ok(())
    }

    #[test]
    fn struct_field_propagates_parent_nulls() -> Result<(), Box<dyn std::error::Error>> {
        let child: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), Some(20), None, None]));
        let fields = Fields::from(vec![Field::new("child", DataType::Int32, true)]);
        let struct_array: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![child.clone()],
            Some(NullBuffer::from(vec![true, false, true, false])),
        ));
        let input_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("struct", struct_array, true)])?;
        let get_indexed = Arc::new(GetIndexedFieldExpr::new(
            Arc::new(Column::new("struct", 0)),
            ScalarValue::from(0_i32),
        ));

        let output = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        assert_eq!(
            output.as_primitive::<Int32Type>(),
            &Int32Array::from(vec![Some(10), None, None, None])
        );

        Ok(())
    }

    #[test]
    fn struct_field_without_parent_nulls_reuses_child() -> Result<(), Box<dyn std::error::Error>> {
        let child: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), None]));
        let fields = Fields::from(vec![Field::new("child", DataType::Int32, true)]);
        let struct_array: ArrayRef = Arc::new(StructArray::new(fields, vec![child.clone()], None));
        let input_batch =
            RecordBatch::try_from_iter_with_nullable(vec![("struct", struct_array, true)])?;
        let get_indexed = Arc::new(GetIndexedFieldExpr::new(
            Arc::new(Column::new("struct", 0)),
            ScalarValue::from(0_i32),
        ));
        let output = get_indexed.evaluate(&input_batch)?.into_array(0)?;
        assert!(Arc::ptr_eq(&output, &child));

        Ok(())
    }

    fn events_type(item_nullable: bool, field_nullable: bool) -> (FieldRef, Fields) {
        let fields = Fields::from(vec![
            Field::new("user_id", DataType::Int64, field_nullable),
            Field::new("amount", DataType::Float64, true),
        ]);
        let item = Field::new_list_field(DataType::Struct(fields.clone()), item_nullable);
        (Arc::new(item), fields)
    }

    // [{10}, null (hides 20), {null}], [], null (hides {30}, {40}), [{50}]
    fn events_with_nulls() -> ListArray {
        let (item, fields) = events_type(true, true);
        let structs = StructArray::new(
            fields,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    None,
                    Some(30),
                    Some(40),
                    Some(50),
                ])),
                Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0])),
            ],
            Some(NullBuffer::from(vec![true, false, true, true, true, true])),
        );
        ListArray::new(
            item,
            OffsetBuffer::new(vec![0, 3, 3, 5, 6].into()),
            Arc::new(structs),
            Some(NullBuffer::from(vec![true, true, false, true])),
        )
    }

    fn events_batch(events: ListArray) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        let events: ArrayRef = Arc::new(events);
        Ok(RecordBatch::try_from_iter_with_nullable(vec![(
            "events", events, true,
        )])?)
    }

    fn get_event(key: impl Into<ScalarValue>) -> GetIndexedFieldExpr {
        GetIndexedFieldExpr::new(Arc::new(Column::new("events", 0)), key.into())
    }

    #[test]
    fn array_struct_field_matches_spark_nulls() -> Result<(), Box<dyn std::error::Error>> {
        let batch = events_batch(events_with_nulls())?;
        let user_ids = ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(10), None, None]),
            Some(vec![]),
            None,
            Some(vec![Some(50)]),
        ]);

        let output = get_event(0_i32).evaluate(&batch)?.into_array(0)?;
        assert_eq!(output.as_list::<i32>(), &user_ids);

        let output = get_event(0_i32)
            .evaluate(&batch.slice(2, 2))?
            .into_array(0)?;
        assert_eq!(output.as_list::<i32>(), &user_ids.slice(2, 2));

        let output = get_event(0_i32)
            .evaluate(&batch.slice(0, 0))?
            .into_array(0)?;
        assert!(output.is_empty());
        Ok(())
    }

    #[test]
    fn array_struct_field_without_null_structs_reuses_values()
    -> Result<(), Box<dyn std::error::Error>> {
        let (item, fields) = events_type(true, true);
        let user_ids: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
        let amounts: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0]));
        let structs = StructArray::new(fields, vec![user_ids.clone(), amounts], None);
        let events = ListArray::new(
            item,
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(structs),
            None,
        );

        let output = get_event(0_i32)
            .evaluate(&events_batch(events)?)?
            .into_array(0)?;
        assert!(Arc::ptr_eq(output.as_list::<i32>().values(), &user_ids));
        Ok(())
    }

    #[test]
    fn array_struct_field_nullability() -> Result<(), Box<dyn std::error::Error>> {
        for (item_nullable, field_nullable, list_nullable) in [
            (false, false, true),
            (false, true, false),
            (true, false, false),
            (true, true, true),
        ] {
            let (item, fields) = events_type(item_nullable, field_nullable);
            let structs = StructArray::new(
                fields,
                vec![
                    Arc::new(Int64Array::from(vec![1, 2])),
                    Arc::new(Float64Array::from(vec![1.0, 2.0])),
                ],
                None,
            );
            let events = ListArray::new(
                item,
                OffsetBuffer::new(vec![0, 1, 2].into()),
                Arc::new(structs),
                None,
            );
            let schema = Arc::new(Schema::new(vec![Field::new(
                "events",
                events.data_type().clone(),
                list_nullable,
            )]));
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(events)])?;
            let expr = get_event(0_i32);
            let expected = DataType::new_list(DataType::Int64, item_nullable || field_nullable);

            assert_eq!(expr.data_type(&schema)?, expected);
            assert_eq!(expr.nullable(&schema)?, list_nullable);
            assert_eq!(expr.evaluate(&batch)?.data_type(), expected);
        }
        Ok(())
    }

    #[test]
    fn array_struct_key_type_selects_field_or_element() -> Result<(), Box<dyn std::error::Error>> {
        let batch = events_batch(events_with_nulls())?.slice(3, 1);

        let field = get_event(1_i32).evaluate(&batch)?.into_array(0)?;
        let amounts =
            ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![Some(6.0)])]);
        assert_eq!(field.as_list::<i32>(), &amounts);

        let element = get_event(1_i64).evaluate(&batch)?.into_array(0)?;
        let user_ids = element.as_struct().column(0);
        assert_eq!(
            user_ids.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![50])
        );
        Ok(())
    }

    #[test]
    fn array_struct_field_of_scalar() -> Result<(), Box<dyn std::error::Error>> {
        let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
        let events = events_with_nulls();
        for (row, expected) in [
            (0, Some(vec![Some(10), None, None])),
            (1, Some(vec![])),
            (2, None),
        ] {
            let scalar = ScalarValue::List(Arc::new(events.slice(row, 1)));
            let expr =
                GetIndexedFieldExpr::new(Arc::new(Literal::new(scalar)), ScalarValue::from(0_i32));
            let output = expr.evaluate(&batch)?;
            assert!(matches!(output, ColumnarValue::Scalar(_)));
            assert_eq!(
                output.into_array(1)?.as_list::<i32>(),
                &ListArray::from_iter_primitive::<Int64Type, _, _>(vec![expected])
            );
        }
        Ok(())
    }

    #[test]
    fn array_struct_field_rejects_invalid_input() -> Result<(), Box<dyn std::error::Error>> {
        let events = events_batch(events_with_nulls())?;
        let ints = events_batch(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1)]),
        ]))?;
        for (batch, ordinal) in [(&events, 2_i32), (&events, -1), (&ints, 0)] {
            let expr = get_event(ordinal);
            assert!(expr.data_type(batch.schema_ref()).is_err());
            assert!(expr.evaluate(batch).is_err());
        }
        Ok(())
    }

    #[test]
    fn array_struct_null_type_field() -> Result<(), Box<dyn std::error::Error>> {
        let fields = Fields::from(vec![Field::new("v", DataType::Null, true)]);
        let structs = StructArray::new(
            fields.clone(),
            vec![Arc::new(NullArray::new(2))],
            Some(NullBuffer::from(vec![true, false])),
        );
        let events = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Struct(fields), true)),
            OffsetBuffer::new(vec![0, 2].into()),
            Arc::new(structs),
            None,
        );

        let output = get_event(0_i32)
            .evaluate(&events_batch(events)?)?
            .into_array(0)?;
        let output = output.as_list::<i32>();
        assert_eq!(output.value_length(0), 2);
        assert_eq!(output.values().data_type(), &DataType::Null);
        Ok(())
    }
}
