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

use auron_jni_bridge::{jni_call, jni_new_string};
use datafusion::{
    common::Result,
    physical_plan::{
        ExecutionPlan,
        metrics::{MetricValue, MetricsSet},
    },
};
use jni::objects::JObject;

pub fn update_metric_node(
    metric_node: JObject,
    execution_plan: Arc<dyn ExecutionPlan>,
) -> Result<()> {
    if metric_node.is_null() {
        return Ok(());
    }

    // update current node
    if let Some(metrics) = execution_plan.metrics() {
        update_metrics(metric_node, &metric_values(&metrics))?;
    }

    // update children nodes
    for (i, &child_plan) in execution_plan.children().iter().enumerate() {
        let child_metric_node = jni_call!(
            MetricNode(metric_node).getChild(i as i32) -> JObject
        )?;
        update_metric_node(child_metric_node.as_obj(), child_plan.clone())?;
    }
    Ok(())
}

fn metric_values(metrics: &MetricsSet) -> Vec<(&str, i64)> {
    let mut values = Vec::with_capacity(metrics.into_iter().len());
    for metric in metrics {
        let value = metric.value();
        if let MetricValue::PruningMetrics {
            pruning_metrics, ..
        } = value
        {
            // DataFusion stores both counters together and returns zero from as_usize().
            let matched_name = match value.name() {
                "row_groups_pruned_statistics" => "row_groups_matched_statistics",
                "row_groups_pruned_bloom_filter" => "row_groups_matched_bloom_filter",
                _ => continue,
            };
            values.push((value.name(), pruning_metrics.pruned() as i64));
            values.push((matched_name, pruning_metrics.matched() as i64));
        } else {
            values.push((value.name(), value.as_usize() as i64));
        }
    }
    values
}

fn update_metrics(metric_node: JObject, metric_values: &[(&str, i64)]) -> Result<()> {
    for &(name, value) in metric_values {
        let jname = jni_new_string!(&name)?;
        jni_call!(MetricNode(metric_node).add(jname.as_obj(), value) -> ())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder};

    use super::*;

    #[test]
    fn report_row_group_pruning_counters_separately() {
        let metrics = ExecutionPlanMetricsSet::new();
        let stats = MetricBuilder::new(&metrics).pruning_metrics("row_groups_pruned_statistics", 0);
        stats.add_pruned(2);
        stats.add_matched(5);
        stats.add_fully_matched(1);
        let bloom =
            MetricBuilder::new(&metrics).pruning_metrics("row_groups_pruned_bloom_filter", 0);
        bloom.add_pruned(1);
        bloom.add_matched(4);
        MetricBuilder::new(&metrics).output_rows(0).add(31);

        assert_eq!(
            metric_values(&metrics.clone_inner()),
            [
                ("row_groups_pruned_statistics", 2),
                ("row_groups_matched_statistics", 5),
                ("row_groups_pruned_bloom_filter", 1),
                ("row_groups_matched_bloom_filter", 4),
                ("output_rows", 31),
            ]
        );
    }
}
