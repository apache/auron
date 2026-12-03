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
    array::{ArrayRef, BooleanArray, MapArray, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    common::Result,
    logical_expr::{ColumnarValue, Operator, Volatility, create_udf},
    physical_expr::{
        PhysicalExprRef, ScalarFunctionExpr,
        expressions::{BinaryExpr, Column, Literal},
    },
};
use datafusion_ext_commons::df_execution_err;
use datafusion_ext_exprs::get_map_value::GetMapValueExpr;
use datafusion_ext_plans::common::cached_exprs_evaluator::CachedExprsEvaluator;
use parking_lot::Mutex;

#[test]
fn both_flags_read_the_same_map_lookup_result() -> Result<()> {
    let maps = MapArray::new_from_strings(
        ["d1", "d7", "d1", "d1"].into_iter(),
        &StringArray::from(vec!["active", "new", "active", "new"]),
        &[0, 1, 2, 3, 4],
    )?;
    let keys = StringArray::from(vec![Some("d1"), Some("d7"), Some("missing"), None]);
    let batch = RecordBatch::try_from_iter(vec![
        ("m", Arc::new(maps) as ArrayRef),
        ("k", Arc::new(keys)),
    ])?;

    let results = Arc::new(Mutex::new(Vec::new()));
    let flags = ["active", "new"].map(|label| {
        let lookup = Arc::new(GetMapValueExpr::new(
            Arc::new(Column::new("m", 0)),
            Arc::new(Column::new("k", 1)),
        ));
        // Distinct observers let us check which Arrow array each equality actually received.
        let seen = Arc::clone(&results);
        let observe = create_udf(
            label,
            vec![DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(move |args| {
                let ColumnarValue::Array(values) = &args[0] else {
                    return df_execution_err!("expected a map lookup result column");
                };
                seen.lock().push(Arc::clone(values));
                Ok(args[0].clone())
            }),
        );
        let value = Arc::new(ScalarFunctionExpr::new(
            label,
            Arc::new(observe),
            vec![lookup],
            Arc::new(Field::new("value", DataType::Utf8, true)),
            Arc::default(),
        ));
        Arc::new(BinaryExpr::new(
            value,
            Operator::Eq,
            Arc::new(Literal::new(label.into())),
        )) as PhysicalExprRef
    });
    let schema = Arc::new(Schema::new(vec![
        Field::new("is_active", DataType::Boolean, true),
        Field::new("is_new", DataType::Boolean, true),
    ]));
    let evaluator = CachedExprsEvaluator::try_new(vec![], flags.to_vec(), schema)?;
    let output = evaluator.filter_project(&batch)?;
    for (column, expected) in output.columns().iter().zip([
        vec![Some(true), Some(false), None, None],
        vec![Some(false), Some(true), None, None],
    ]) {
        assert_eq!(
            column.as_any().downcast_ref::<BooleanArray>(),
            Some(&BooleanArray::from(expected))
        );
    }
    let seen = results.lock();
    assert_eq!(seen.len(), 2);
    assert!(Arc::ptr_eq(&seen[0], &seen[1]));
    Ok(())
}
