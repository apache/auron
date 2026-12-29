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

use crate::create_auron_ext_udf;
use arrow::{
    array::{
        Array, ArrayRef, AsArray, Int32Array, Int64Array, ListArray, NullArray, StringArray,
        StructArray,
        builder::{Int32Builder, MapBuilder, StringBuilder},
    },
    datatypes::{DataType, Field, Int32Type, TimeUnit},
};
use datafusion::{
    common::{Result, ScalarValue, config::ConfigOptions},
    logical_expr::{ColumnarValue, ScalarFunctionArgs},
};

fn invoke(
    name: &str,
    values: Vec<ColumnarValue>,
    return_type: DataType,
    rows: usize,
) -> Result<ColumnarValue> {
    let types = values
        .iter()
        .map(ColumnarValue::data_type)
        .collect::<Vec<_>>();
    let udf = create_auron_ext_udf(name, 0, types.clone(), return_type.clone())?;
    udf.invoke_with_args(ScalarFunctionArgs {
        args: values,
        arg_fields: types
            .into_iter()
            .map(|dt| Arc::new(Field::new("arg", dt, true)))
            .collect(),
        number_rows: rows,
        return_field: Arc::new(Field::new("result", return_type, true)),
        config_options: Arc::new(ConfigOptions::default()),
    })
}

#[test]
fn sha_widths_are_distinct_udfs() -> Result<()> {
    let sha224 = create_auron_ext_udf("Spark_Sha224", 0, vec![DataType::Binary], DataType::Utf8)?;
    let sha256 = create_auron_ext_udf("Spark_Sha256", 0, vec![DataType::Binary], DataType::Utf8)?;
    assert_ne!(sha224, sha256);
    for (name, expected) in [
        (
            "Spark_Sha224",
            "d14a028c2a3a2bc9476102bb288234c415a2b01f828ea62ac5b3e42f",
        ),
        (
            "Spark_Sha256",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        ),
    ] {
        let value = invoke(
            name,
            vec![ColumnarValue::Scalar(ScalarValue::Binary(Some(vec![])))],
            DataType::Utf8,
            4,
        )?;
        assert_eq!(
            ScalarValue::try_from_array(value.into_array(1)?.as_ref(), 0)?,
            ScalarValue::Utf8(Some(expected.into()))
        );
    }
    Ok(())
}

#[test]
fn xxhash64_scalar_array_and_empty_inputs() -> Result<()> {
    let scalar = ColumnarValue::Scalar(ScalarValue::Int64(Some(1)));
    for rows in [0, 1, 4] {
        let result = invoke(
            "Spark_XxHash64",
            vec![scalar.clone()],
            DataType::Int64,
            rows,
        )?;
        assert!(matches!(result, ColumnarValue::Scalar(_)));
        assert_eq!(
            ScalarValue::try_from_array(result.into_array(1)?.as_ref(), 0)?,
            ScalarValue::Int64(Some(-7001672635703045582))
        );
    }
    for values in [vec![], vec![Some(1)], vec![Some(1), None, Some(0)]] {
        let input = Int64Array::from(values);
        let rows = input.len();
        let expected: ArrayRef = Arc::new(
            Int64Array::from(vec![
                Some(-7001672635703045582),
                Some(42),
                Some(-5252525462095825812),
            ])
            .slice(0, rows),
        );
        let result = invoke(
            "Spark_XxHash64",
            vec![ColumnarValue::Array(Arc::new(input))],
            DataType::Int64,
            rows,
        )?;
        assert!(matches!(result, ColumnarValue::Array(_)));
        assert_eq!(&result.into_array(rows)?, &expected);
    }
    Ok(())
}

#[test]
fn date_parts_keep_function_identity_and_session_timezone() -> Result<()> {
    let timestamp =
        ColumnarValue::Scalar(ScalarValue::TimestampMillisecond(Some(1709251200000), None));
    let timezone = ColumnarValue::Scalar(ScalarValue::Utf8(Some("America/Los_Angeles".into())));
    let types = vec![
        DataType::Timestamp(TimeUnit::Millisecond, None),
        DataType::Utf8,
    ];
    let year = create_auron_ext_udf("Spark_Year", 0, types.clone(), DataType::Int32)?;
    let month = create_auron_ext_udf("Spark_Month", 0, types, DataType::Int32)?;
    assert_ne!(year, month);
    for (name, expected) in [
        ("Spark_Year", 2024),
        ("Spark_Month", 2),
        ("Spark_Day", 29),
        ("Spark_Hour", 16),
        ("Spark_DayOfWeek", 5),
    ] {
        let result = invoke(
            name,
            vec![timestamp.clone(), timezone.clone()],
            DataType::Int32,
            4,
        )?;
        assert_eq!(
            &result.into_array(4)?,
            &(Arc::new(Int32Array::from(vec![expected; 4])) as ArrayRef)
        );
    }
    Ok(())
}

#[test]
fn strings_preserve_nulls_unicode_and_scalar_broadcast() -> Result<()> {
    let input = ColumnarValue::Array(Arc::new(StringArray::from(vec![
        Some("你好abc"),
        None,
        Some("xyz"),
    ])));
    let result = invoke(
        "Spark_Substring",
        vec![
            input,
            ColumnarValue::Scalar(ScalarValue::Int64(Some(2))),
            ColumnarValue::Scalar(ScalarValue::Int64(Some(2))),
        ],
        DataType::Utf8,
        3,
    )?;
    assert_eq!(
        &result.into_array(3)?,
        &(Arc::new(StringArray::from(vec![Some("好a"), None, Some("yz")])) as ArrayRef)
    );
    Ok(())
}

#[test]
fn sha2_coerces_string_arrays_before_invocation() -> Result<()> {
    let input = ColumnarValue::Array(Arc::new(StringArray::from(vec![
        Some(""),
        Some("abc"),
        None,
    ])));
    let result = invoke("Spark_Sha256", vec![input], DataType::Utf8, 3)?;
    let expected: ArrayRef = Arc::new(StringArray::from(vec![
        Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
        Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
        None,
    ]));
    assert_eq!(&result.into_array(3)?, &expected);
    Ok(())
}

#[test]
fn make_array_coerces_nested_nullability_before_flatten() -> Result<()> {
    let nonnull_type = DataType::List(Arc::new(Field::new("item", DataType::Int32, false)));
    let input = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(1), Some(2), Some(3)]),
        Some(vec![]),
        None,
    ]);
    let input = datafusion_ext_commons::arrow::cast::cast(&input, &nonnull_type)?;
    let literal = ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![None, Some(5)])]);
    let element_type = literal.data_type().clone();
    let return_type = DataType::List(Arc::new(Field::new("item", element_type.clone(), true)));
    for rows in [1, 0, 3] {
        let result = invoke(
            "Spark_MakeArray",
            vec![
                ColumnarValue::Array(input.slice(0, rows)),
                ColumnarValue::Scalar(ScalarValue::List(Arc::new(literal.clone()))),
            ],
            return_type.clone(),
            rows,
        )?;
        assert_eq!(result.data_type(), return_type);
        let flattened = invoke(
            "Spark_ArrayFlatten",
            vec![result],
            element_type.clone(),
            rows,
        )?;
        let expected: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2), Some(3), None, Some(5)]),
            Some(vec![None, Some(5)]),
            None,
        ]));
        assert_eq!(&flattened.into_array(rows)?, &expected.slice(0, rows));
    }
    Ok(())
}

#[test]
fn make_array_preserves_null_column_row_counts() -> Result<()> {
    let return_type = DataType::List(Arc::new(Field::new("element", DataType::Null, true)));
    for rows in [0, 1, 3] {
        for extra_null in [false, true] {
            let mut args = vec![ColumnarValue::Array(Arc::new(NullArray::new(rows)))];
            if extra_null {
                args.push(ColumnarValue::Scalar(ScalarValue::Null));
            }
            let width = args.len();
            let result = invoke("Spark_MakeArray", args, return_type.clone(), rows)?;
            assert!(matches!(result, ColumnarValue::Array(_)));
            let result = result.into_array(rows)?;
            let lists = result.as_list::<i32>();
            assert_eq!(lists.len(), rows);
            assert_eq!(lists.null_count(), 0);
            for row in 0..rows {
                assert_eq!(lists.value_length(row) as usize, width);
                assert_eq!(lists.value(row).logical_null_count(), width);
            }
        }
    }
    Ok(())
}

#[test]
fn make_array_preserves_scalar_and_empty_results() -> Result<()> {
    for rows in [0, 1, 3] {
        for count in [0, 1, 2] {
            let return_type = DataType::List(Arc::new(Field::new("item", DataType::Null, true)));
            let result = invoke(
                "Spark_MakeArray",
                vec![ColumnarValue::Scalar(ScalarValue::Null); count],
                return_type.clone(),
                rows,
            )?;
            assert!(matches!(result, ColumnarValue::Scalar(_)));
            assert_eq!(result.data_type(), return_type);
            let result = result.into_array(rows)?;
            let lists = result.as_list::<i32>();
            assert_eq!(lists.len(), rows);
            for row in 0..rows {
                assert_eq!(lists.value_length(row) as usize, count);
            }
        }
    }
    let return_type = DataType::List(Arc::new(Field::new("item", DataType::Int32, false)));
    let result = invoke(
        "Spark_MakeArray",
        vec![ColumnarValue::Scalar(ScalarValue::Int32(Some(7)))],
        return_type.clone(),
        3,
    )?;
    assert!(matches!(result, ColumnarValue::Scalar(_)));
    assert_eq!(result.data_type(), return_type);
    assert_eq!(
        result
            .into_array(3)?
            .as_list::<i32>()
            .values()
            .as_primitive::<Int32Type>()
            .values(),
        &[7, 7, 7]
    );
    Ok(())
}

#[test]
fn make_array_coerces_struct_fields_by_position() -> Result<()> {
    let input = StructArray::from(vec![(
        Arc::new(Field::new("left", DataType::Int32, false)),
        Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
    )]);
    let literal = StructArray::from(vec![(
        Arc::new(Field::new("right", DataType::Int32, true)),
        Arc::new(Int32Array::from(vec![None])) as ArrayRef,
    )]);
    let element_type = DataType::Struct(vec![Field::new("value", DataType::Int32, true)].into());
    let return_type = DataType::List(Arc::new(Field::new("item", element_type, false)));
    let result = invoke(
        "Spark_MakeArray",
        vec![
            ColumnarValue::Array(Arc::new(input)),
            ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(literal))),
        ],
        return_type.clone(),
        2,
    )?;
    assert_eq!(result.data_type(), return_type);
    let result = result.into_array(2)?;
    let lists = result.as_list::<i32>();
    assert_eq!(lists.value_offsets(), &[0, 2, 4]);
    assert_eq!(
        lists.values().as_struct().column(0).as_ref(),
        &Int32Array::from(vec![Some(1), None, Some(2), None]) as &dyn Array
    );
    Ok(())
}

fn spark_size(input: ColumnarValue, legacy: bool, rows: usize) -> Result<ColumnarValue> {
    invoke(
        "Spark_Size",
        vec![
            input,
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(legacy))),
        ],
        DataType::Int32,
        rows,
    )
}

fn sizes(result: ColumnarValue, rows: usize) -> Result<Vec<Option<i32>>> {
    let array = result.into_array(rows)?;
    assert_eq!(array.data_type(), &DataType::Int32);
    Ok(array.as_primitive::<Int32Type>().iter().collect())
}

fn size_test_lists() -> ListArray {
    ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1), Some(2), Some(3)]),
        Some(vec![]),
        None,
        Some(vec![None, Some(5)]),
    ])
}

#[test]
fn size_counts_lists_in_both_null_modes() -> Result<()> {
    let lists: ArrayRef = Arc::new(size_test_lists());
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(lists.clone()), true, 4)?, 4)?,
        vec![Some(3), Some(0), Some(-1), Some(2)]
    );
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(lists), false, 4)?, 4)?,
        vec![Some(3), Some(0), None, Some(2)]
    );
    Ok(())
}

#[test]
fn size_counts_map_entries_in_both_null_modes() -> Result<()> {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    builder.keys().append_value("a");
    builder.values().append_value(1);
    builder.keys().append_value("b");
    builder.values().append_null();
    builder.append(true)?;
    builder.append(true)?;
    builder.append(false)?;
    let maps: ArrayRef = Arc::new(builder.finish());
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(maps.clone()), true, 3)?, 3)?,
        vec![Some(2), Some(0), Some(-1)]
    );
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(maps), false, 3)?, 3)?,
        vec![Some(2), Some(0), None]
    );
    Ok(())
}

#[test]
fn size_respects_sliced_input() -> Result<()> {
    let sliced: ArrayRef = Arc::new(size_test_lists().slice(2, 2));
    assert_eq!(
        sizes(
            spark_size(ColumnarValue::Array(sliced.clone()), true, 2)?,
            2
        )?,
        vec![Some(-1), Some(2)]
    );
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(sliced), false, 2)?, 2)?,
        vec![None, Some(2)]
    );
    Ok(())
}

#[test]
fn size_of_null_array_and_empty_batch() -> Result<()> {
    let nulls: ArrayRef = Arc::new(NullArray::new(2));
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(nulls.clone()), true, 2)?, 2)?,
        vec![Some(-1), Some(-1)]
    );
    assert_eq!(
        sizes(spark_size(ColumnarValue::Array(nulls), false, 2)?, 2)?,
        vec![None, None]
    );
    let empty: ArrayRef = Arc::new(size_test_lists().slice(0, 0));
    for legacy in [true, false] {
        assert!(
            sizes(
                spark_size(ColumnarValue::Array(empty.clone()), legacy, 0)?,
                0
            )?
            .is_empty()
        );
    }
    Ok(())
}

#[test]
fn size_of_scalars_in_both_null_modes() -> Result<()> {
    let list_type = DataType::new_list(DataType::Int32, true);
    let null_list = ScalarValue::try_from(&list_type)?;
    let two = ScalarValue::List(Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        vec![Some(vec![Some(1), None])],
    )));
    for (input, legacy, expected) in [
        (null_list.clone(), true, Some(-1)),
        (null_list, false, None),
        (ScalarValue::Null, false, None),
        (two.clone(), true, Some(2)),
        (two, false, Some(2)),
    ] {
        let result = spark_size(ColumnarValue::Scalar(input), legacy, 1)?;
        assert!(matches!(result, ColumnarValue::Scalar(_)));
        assert_eq!(sizes(result, 1)?, vec![expected]);
    }
    Ok(())
}

#[test]
fn size_rejects_invalid_legacy_flag() {
    let lists = ColumnarValue::Array(Arc::new(size_test_lists()) as ArrayRef);
    let flags = Arc::new(arrow::array::BooleanArray::from(vec![true; 4])) as ArrayRef;
    for args in [
        vec![lists.clone()],
        vec![
            lists.clone(),
            ColumnarValue::Scalar(ScalarValue::Boolean(None)),
        ],
        vec![
            lists.clone(),
            ColumnarValue::Scalar(ScalarValue::Int32(Some(1))),
        ],
        vec![lists.clone(), ColumnarValue::Array(flags)],
    ] {
        let err = invoke("Spark_Size", args, DataType::Int32, 4)
            .expect_err("invalid legacySizeOfNull flag must fail");
        assert!(err.to_string().contains("Spark_Size: expected"), "{err}");
    }
}
