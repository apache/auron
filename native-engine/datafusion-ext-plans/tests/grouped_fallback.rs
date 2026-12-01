// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::Arc;

use arrow::{
    array::Int64Array,
    datatypes::{DataType, Schema},
};
use datafusion::{
    common::{Result, ScalarValue},
    execution::TaskContext,
    physical_expr::{
        PhysicalExprRef,
        expressions::{CastExpr, Literal},
    },
    physical_plan::placeholder_row::PlaceholderRowExec,
};
use datafusion_ext_plans::{common::lazy::materialize_stream, project_exec::ProjectExec};
use futures::TryStreamExt;

fn lit(n: i64) -> PhysicalExprRef {
    Arc::new(Literal::new(ScalarValue::Int64(Some(n))))
}

#[tokio::test]
async fn evaluator_receives_only_requested_project_outputs() -> Result<()> {
    let input = Arc::new(PlaceholderRowExec::new(Arc::new(Schema::empty())));
    let invalid_cast = Arc::new(CastExpr::new(
        Arc::new(Literal::new(ScalarValue::from("invalid integer"))),
        DataType::Int64,
        None,
    ));
    let project = ProjectExec::try_new(
        vec![
            (lit(1), "a".into()),
            (invalid_cast, "bad".into()),
            (lit(3), "c".into()),
        ],
        input,
    )?;
    let context = Arc::new(TaskContext::default());
    assert!(
        project
            .execute_optimized(0, context.clone(), Some(vec![3]))
            .is_err()
    );
    for (projection, expected) in [
        (vec![0], vec![1]),
        (vec![2, 0, 2], vec![3, 1, 3]),
        (vec![], vec![]),
    ] {
        let stream = project.execute_optimized(0, context.clone(), Some(projection))?;
        let batches: Vec<_> = materialize_stream(stream).try_collect().await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        let values: Vec<_> = batches[0]
            .columns()
            .iter()
            .map(|a| {
                a.as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("Int64 output")
                    .value(0)
            })
            .collect();
        assert_eq!(values, expected);
    }
    Ok(())
}
