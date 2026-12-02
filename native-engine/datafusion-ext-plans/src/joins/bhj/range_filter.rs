// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use datafusion::{
    logical_expr::Operator,
    physical_expr::{
        PhysicalExprRef,
        expressions::{BinaryExpr, Column, IsNotNullExpr, SCAndExpr},
    },
    physical_plan::ExecutionPlan,
};

use crate::{
    filter_exec::FilterExec, parquet_exec::ParquetExec, project_exec::ProjectExec,
    rename_columns_exec::RenameColumnsExec,
};

// Rebuild only the path to a scan that accepts the range, preserving metrics
// and properties.
pub(crate) fn probe_with_range_filter(
    plan: &Arc<dyn ExecutionPlan>,
    key_index: usize,
    bounds: impl FnOnce() -> Option<(i64, i64)>,
) -> Option<Arc<dyn ExecutionPlan>> {
    if let Some(scan) = plan.downcast_ref::<ParquetExec>() {
        return Some(Arc::new(scan.with_join_range_filter(key_index, bounds)?));
    }
    let [input] = plan.children().try_into().ok()?;
    if let Some(project) = plan.downcast_ref::<ProjectExec>() {
        let index = project.direct_input_column(key_index)?;
        let input = probe_with_range_filter(input, index, bounds)?;
        return Some(Arc::new(project.with_equivalent_input(input)));
    }
    if let Some(rename) = plan.downcast_ref::<RenameColumnsExec>() {
        let input = probe_with_range_filter(input, key_index, bounds)?;
        return Some(Arc::new(rename.with_equivalent_input(input)));
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>()
        && filter.predicates().iter().all(is_not_null_conjunction)
    {
        let input = probe_with_range_filter(input, key_index, bounds)?;
        return Some(Arc::new(filter.with_equivalent_input(input)));
    }
    None
}

fn is_not_null_conjunction(predicate: &PhysicalExprRef) -> bool {
    if let Some(and) = predicate.downcast_ref::<SCAndExpr>() {
        return is_not_null_conjunction(&and.left) && is_not_null_conjunction(&and.right);
    }
    if let Some(binary) = predicate.downcast_ref::<BinaryExpr>()
        && matches!(binary.op(), Operator::And)
    {
        return is_not_null_conjunction(binary.left()) && is_not_null_conjunction(binary.right());
    }
    predicate
        .downcast_ref::<IsNotNullExpr>()
        .is_some_and(|expr| expr.arg().is::<Column>())
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::{
        common::{Result, ScalarValue},
        datasource::physical_plan::FileScanConfigBuilder,
        execution::object_store::ObjectStoreUrl,
        physical_expr::expressions::Literal,
    };
    use datafusion_datasource_parquet::source::ParquetSource;

    use super::*;

    #[test]
    fn probe_range_crosses_only_conjunctions_of_column_null_checks() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("payload", DataType::Int32, true),
        ]));
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema)),
        )
        .build();
        let scan = Arc::new(
            ParquetExec::new(config, String::new(), None).with_accepts_join_range_filter(true),
        );
        let key = Arc::new(IsNotNullExpr::new(Arc::new(Column::new("key", 0))));
        let payload = Arc::new(Column::new("payload", 1));
        let payload_is_not_null = Arc::new(IsNotNullExpr::new(payload.clone()));

        let merged = Arc::new(BinaryExpr::new(
            key.clone(),
            Operator::And,
            payload_is_not_null.clone(),
        ));
        let short_circuit = Arc::new(SCAndExpr::new(key.clone(), payload_is_not_null.clone()));
        let disjunction = Arc::new(BinaryExpr::new(
            key.clone(),
            Operator::Or,
            payload_is_not_null,
        ));
        let comparison = Arc::new(BinaryExpr::new(
            payload,
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let mixed = Arc::new(BinaryExpr::new(key, Operator::And, comparison));

        let cases: [(PhysicalExprRef, bool); 4] = [
            (merged, true),
            (short_circuit, true),
            (disjunction, false),
            (mixed, false),
        ];
        for (predicate, expected) in cases {
            let plan: Arc<dyn ExecutionPlan> =
                Arc::new(FilterExec::try_new(vec![predicate.clone()], scan.clone())?);
            let rewritten = probe_with_range_filter(&plan, 0, || {
                assert!(
                    expected,
                    "range computed for unsupported predicate {predicate}"
                );
                Some((1, 2))
            });
            assert_eq!(rewritten.is_some(), expected, "predicate {predicate}");
            if let Some(rewritten) = rewritten {
                let filter = rewritten
                    .downcast_ref::<FilterExec>()
                    .expect("expected the rewritten plan to preserve FilterExec");
                assert!(Arc::ptr_eq(&filter.predicates()[0], &predicate));
                assert_eq!(rewritten.schema(), plan.schema());
            }
        }
        Ok(())
    }
}
