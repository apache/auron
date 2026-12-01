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
    cell::RefCell,
    collections::{HashMap, HashSet},
    fmt::{Debug, Display, Formatter},
    hash::{Hash, Hasher},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{Array, ArrayRef, BooleanArray},
    compute::{filter, filter_record_batch, prep_null_mask_filter},
    datatypes::{DataType, Schema, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use datafusion::{
    common::{
        Result, ScalarValue,
        cast::{as_boolean_array, as_struct_array},
        tree_node::{Transformed, TreeNode},
    },
    logical_expr::Operator,
    physical_expr::{
        PhysicalExpr, PhysicalExprRef, ScalarFunctionExpr,
        expressions::{BinaryExpr, CaseExpr, CastExpr, Column, Literal, NoOp, SCAndExpr, SCOrExpr},
    },
    physical_expr_common::{
        physical_expr::{DynEq, is_volatile},
        utils::scatter,
    },
    physical_plan::ColumnarValue,
};
use datafusion_ext_commons::{
    arrow::cast::cast, downcast_any, downcast_any_dyn, uda::UserDefinedArray,
};
use datafusion_ext_exprs::{
    cast::TryCastExpr, get_map_value::GetMapValueExpr, spark_udf_wrapper::SparkUDFWrapperExpr,
};
use itertools::Itertools;
use parking_lot::Mutex;

use super::lazy::{CACHE, ColumnBatch, LazyBatch, LazyBatchRef, column, compose_selection};

pub struct CachedExprsEvaluator {
    transformed_projection_exprs: Vec<(PhysicalExprRef, Vec<usize>)>,
    fused_outputs: Vec<FusedOutput>,
    transformed_pruned_filter_exprs: Vec<(PhysicalExprRef, Vec<usize>)>,
    output_schema: SchemaRef,
    cache: Cache,
}

impl CachedExprsEvaluator {
    pub fn try_new(
        filter_exprs: Vec<PhysicalExprRef>,
        projection_exprs: Vec<PhysicalExprRef>,
        output_schema: SchemaRef,
    ) -> Result<Self> {
        Self::build(
            filter_exprs,
            projection_exprs,
            output_schema,
            MapReuse::Lookups,
        )
    }

    pub fn try_new_with_map_lookup_reuse(
        filter_exprs: Vec<PhysicalExprRef>,
        projection_exprs: Vec<PhysicalExprRef>,
        output_schema: SchemaRef,
        reuse_dynamic_map_lookups: bool,
    ) -> Result<Self> {
        let reuse = if reuse_dynamic_map_lookups {
            MapReuse::LookupsAndKeys
        } else {
            MapReuse::Disabled
        };
        Self::build(filter_exprs, projection_exprs, output_schema, reuse)
    }

    fn build(
        filter_exprs: Vec<PhysicalExprRef>,
        projection_exprs: Vec<PhysicalExprRef>,
        output_schema: SchemaRef,
        reuse: MapReuse,
    ) -> Result<Self> {
        let (projection_exprs, fused_outputs) = fuse_projection_fallbacks(projection_exprs);
        let num_filters = filter_exprs.len();
        let exprs = [filter_exprs, projection_exprs].concat();
        let (transformed_exprs, cache) = if exprs.iter().any(contains_dynamic_map) {
            cache_dynamic_map_exprs(&exprs, num_filters, reuse)?
        } else {
            transform_to_cached_exprs(&exprs)?
        };
        let (transformed_filter_exprs, transformed_projection_exprs) =
            transformed_exprs.split_at(num_filters);

        let transformed_pruned_filter_exprs = transformed_filter_exprs
            .into_iter()
            .map(|expr| prune_expr_cols(expr))
            .collect();
        let transformed_projection_exprs = transformed_projection_exprs
            .iter()
            .map(prune_expr_cols)
            .collect();

        Ok(Self {
            transformed_projection_exprs,
            fused_outputs,
            transformed_pruned_filter_exprs,
            output_schema,
            cache,
        })
    }

    pub fn filter(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let projections = batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| Arc::new(Column::new(field.name(), index)) as PhysicalExprRef)
            .collect::<Vec<_>>();
        CACHE.with_scope(|| {
            self.cache.with(|_| {
                self.evaluate_impl(
                    batch,
                    &projections.iter().map(prune_expr_cols).collect::<Vec<_>>(),
                    &[],
                    batch.schema(),
                )?
                .materialize()
            })
        })
    }

    pub fn filter_project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        self.evaluate_optimized(batch)?.materialize()
    }

    pub(crate) fn evaluate_optimized(&self, batch: &dyn LazyBatch) -> Result<LazyBatchRef> {
        CACHE.with_scope(|| {
            self.cache.with(|_| {
                self.evaluate_impl(
                    batch,
                    &self.transformed_projection_exprs,
                    &self.fused_outputs,
                    self.output_schema.clone(),
                )
            })
        })
    }

    fn evaluate_impl(
        &self,
        batch: &dyn LazyBatch,
        projections: &[(PhysicalExprRef, Vec<usize>)],
        fused_outputs: &[FusedOutput],
        schema: SchemaRef,
    ) -> Result<LazyBatchRef> {
        let extra_outputs: usize = fused_outputs
            .iter()
            .map(|group| group.ordinals.len() - 1)
            .sum();
        if projections.len() + extra_outputs != schema.fields().len() {
            return Err(datafusion::common::DataFusionError::Execution(
                "project expression count mismatch".to_owned(),
            ));
        }
        let mut state = BatchState::new(batch);
        for (expr, dependencies) in &self.transformed_pruned_filter_exprs {
            if state.rows() == 0 {
                break;
            }
            let input = state.input(dependencies)?;
            match filter_one_pred(&input, expr)? {
                FilterStat::AllRetained => {}
                FilterStat::AllFiltered => return Ok(Arc::new(RecordBatch::new_empty(schema))),
                FilterStat::Some(relative) => {
                    self.cache.update_all(|value| {
                        Ok(match value {
                            Some(ColumnarValue::Array(array)) => Some(ColumnarValue::Array(
                                if let Some(uda) = array.as_any().downcast_ref::<UserDefinedArray>()
                                {
                                    Arc::new(uda.filter(&relative)?)
                                } else {
                                    filter(array.as_ref(), &relative)?
                                },
                            )),
                            value => value,
                        })
                    })?;
                    state.advance(&relative)?;
                }
            }
        }
        if state.rows() == 0 {
            return Ok(Arc::new(RecordBatch::new_empty(schema)));
        }
        enum ProjectionOutput {
            Direct(usize),
            Computed(super::lazy::LazyColumnRef),
        }
        let computed = |array: ArrayRef, output_index| -> Result<ProjectionOutput> {
            let data_type = schema.field(output_index).data_type();
            Ok(ProjectionOutput::Computed(column(
                if array.data_type() == data_type {
                    array
                } else {
                    cast(array.as_ref(), data_type)?
                },
            )))
        };
        let mut pending = Vec::with_capacity(schema.fields().len());
        let mut groups = fused_outputs.iter().peekable();
        for (index, (expr, dependencies)) in projections.iter().enumerate() {
            if let Some(col) = expr.downcast_ref::<Column>() {
                let source = dependencies[col.index()];
                if batch.schema().field(source).data_type()
                    == schema.field(pending.len()).data_type()
                {
                    pending.push(ProjectionOutput::Direct(source));
                    continue;
                }
            }
            let input = state.input(dependencies)?;
            let array = expr.evaluate(&input)?.into_array(state.rows())?;
            if let Some(group) = groups.next_if(|group| group.expr_index == index) {
                let fields = as_struct_array(&array)?;
                for &ordinal in &group.ordinals {
                    pending.push(computed(fields.column(ordinal).clone(), pending.len())?);
                }
            } else {
                pending.push(computed(array, pending.len())?);
            }
        }
        let mut outputs = HashMap::new();
        let columns = pending
            .into_iter()
            .map(|output| match output {
                ProjectionOutput::Computed(col) => Ok(col),
                ProjectionOutput::Direct(index) => {
                    if let Some(output) = outputs.get(&index) {
                        return Ok(Arc::clone(output));
                    }
                    let output = state.output(index)?;
                    outputs.insert(index, output.clone());
                    Ok(output)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        ColumnBatch::try_new(schema, columns, state.rows())
    }
}

struct Dependency {
    array: ArrayRef,
    selection: Option<BooleanArray>,
    stage: usize,
}

struct BatchState<'a> {
    batch: &'a dyn LazyBatch,
    selection: Option<BooleanArray>,
    stage: usize,
    dependencies: Vec<Option<Dependency>>,
    relative_masks: HashMap<usize, BooleanArray>,
}

impl<'a> BatchState<'a> {
    fn new(batch: &'a dyn LazyBatch) -> Self {
        Self {
            batch,
            selection: None,
            stage: 0,
            dependencies: (0..batch.schema().fields().len()).map(|_| None).collect(),
            relative_masks: HashMap::new(),
        }
    }

    fn rows(&self) -> usize {
        self.selection
            .as_ref()
            .map_or(self.batch.num_rows(), BooleanArray::true_count)
    }

    fn advance(&mut self, relative: &BooleanArray) -> Result<()> {
        self.selection = Some(match &self.selection {
            Some(selection) => compose_selection(selection, relative)?,
            None => relative.clone(),
        });
        self.stage += 1;
        self.relative_masks.clear();
        Ok(())
    }

    fn dependency(&mut self, index: usize) -> Result<ArrayRef> {
        if let Some(dependency) = &mut self.dependencies[index] {
            if dependency.stage != self.stage {
                let relative = if let Some(relative) = self.relative_masks.get(&dependency.stage) {
                    relative.clone()
                } else {
                    let selection = self.selection.as_ref().expect("selection advanced");
                    let relative = match &dependency.selection {
                        Some(prefix) => as_boolean_array(&filter(selection, prefix)?)?.clone(),
                        None => selection.clone(),
                    };
                    self.relative_masks
                        .insert(dependency.stage, relative.clone());
                    relative
                };
                dependency.array = filter(dependency.array.as_ref(), &relative)?;
                dependency.selection = self.selection.clone();
                dependency.stage = self.stage;
            }
            return Ok(dependency.array.clone());
        }
        let col = self.batch.get_column(index)?;
        let array = match &self.selection {
            Some(selection) => col.materialize_selection(selection)?,
            None => col.materialize()?,
        };
        self.dependencies[index] = Some(Dependency {
            array: array.clone(),
            selection: self.selection.clone(),
            stage: self.stage,
        });
        Ok(array)
    }

    fn input(&mut self, dependencies: &[usize]) -> Result<RecordBatch> {
        let columns = dependencies
            .iter()
            .map(|&index| self.dependency(index))
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new_with_options(
            Arc::new(self.batch.schema().project(dependencies)?),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(self.rows())),
        )?)
    }

    fn output(&mut self, index: usize) -> Result<super::lazy::LazyColumnRef> {
        if self.dependencies[index].is_some() {
            return Ok(column(self.dependency(index)?));
        }
        let col = self.batch.get_column(index)?;
        match &self.selection {
            Some(selection) => col.filter(selection),
            None => Ok(col),
        }
    }
}

struct FusedOutput {
    expr_index: usize,
    ordinals: Vec<usize>,
}

/// Only projection roots see the same surviving rows. Filter predicates and conditional
/// children can execute on different selections.
fn fuse_projection_fallbacks(
    exprs: Vec<PhysicalExprRef>,
) -> (Vec<PhysicalExprRef>, Vec<FusedOutput>) {
    let mut prepared = Vec::new();
    let mut groups = Vec::new();
    let mut copied_until = 0;
    let mut end = 0;
    let options = |expr: &PhysicalExprRef| {
        expr.downcast_ref::<SparkUDFWrapperExpr>()
            .and_then(SparkUDFWrapperExpr::fusion_options)
    };
    for run in exprs.chunk_by(|a, b| options(a) == options(b)) {
        let start = end;
        end += run.len();
        if run.len() < 2 {
            continue;
        }
        if let Some((max_fields, _)) = options(&run[0])
            && let Some((kernel, ordinals)) = fuse_run(run, max_fields)
        {
            prepared.extend_from_slice(&exprs[copied_until..start]);
            groups.push(FusedOutput {
                expr_index: prepared.len(),
                ordinals,
            });
            prepared.push(kernel);
            copied_until = end;
        }
    }
    if groups.is_empty() {
        return (exprs, groups);
    }
    prepared.extend_from_slice(&exprs[copied_until..]);
    (prepared, groups)
}

fn fuse_run(run: &[PhysicalExprRef], max_fields: u32) -> Option<(PhysicalExprRef, Vec<usize>)> {
    let mut wrappers = Vec::new();
    let mut indices = HashMap::new();
    let mut ordinals = Vec::new();
    for expr in run {
        let wrapper = expr.downcast_ref::<SparkUDFWrapperExpr>()?;
        let index = indices.entry(expr).or_insert_with(|| {
            wrappers.push(wrapper);
            wrappers.len() - 1
        });
        if wrappers.len() > max_fields as usize {
            return None;
        }
        ordinals.push(*index);
    }
    Some((SparkUDFWrapperExpr::fuse(&wrappers)?, ordinals))
}

fn transform_to_cached_exprs(exprs: &[PhysicalExprRef]) -> Result<(Vec<PhysicalExprRef>, Cache)> {
    // count all children exprs
    fn count(expr: &PhysicalExprRef, expr_counts: &mut HashMap<ExprKey, usize>) {
        expr_counts
            .entry(ExprKey(expr.clone()))
            .and_modify(|count| *count += 1)
            .or_insert(1);
        expr.children()
            .iter()
            .for_each(|child| count(&child, expr_counts));
    }
    let mut expr_counts = HashMap::new();
    for expr in exprs {
        count(expr, &mut expr_counts);
    }

    // find all duplicated exprs (which count is larger than its parent)
    fn collect_dups(
        expr: &PhysicalExprRef,
        parent_count: usize,
        expr_counts: &HashMap<ExprKey, usize>,
        dups: &mut HashSet<ExprKey>,
    ) {
        // ignore trivial leaf exprs
        if matches!(downcast_any_dyn!(expr, NoOp), Ok(_))
            || matches!(downcast_any_dyn!(expr, Column), Ok(_))
            || matches!(downcast_any_dyn!(expr, Literal), Ok(_))
        {
            return;
        }

        // insert exprs with occurrences more than its parent
        let expr_key = ExprKey(expr.clone());
        let current_count = expr_counts.get(&expr_key).cloned().unwrap_or(0);
        if current_count > parent_count {
            dups.insert(expr_key);
        }

        // traverse children, excluding exprs with short circuiting evaluation
        if matches!(downcast_any_dyn!(expr, CaseExpr), Ok(_))
            || matches!(downcast_any_dyn!(expr, SCAndExpr), Ok(_))
            || matches!(downcast_any_dyn!(expr, SCOrExpr), Ok(_))
            || matches!(downcast_any_dyn!(expr, BinaryExpr), Ok(e) if e.op() == &Operator::And)
            || matches!(downcast_any_dyn!(expr, BinaryExpr), Ok(e) if e.op() == &Operator::Or)
        {
            // short circuiting expression - only first child can be cached
            // first `when` expr can also be cached
            collect_dups(&expr.children()[0], current_count, expr_counts, dups);
            if let Ok(case_expr) = downcast_any_dyn!(expr, CaseExpr)
                && case_expr.expr().is_some()
            {
                let children = case_expr.children();
                if children.len() >= 2 {
                    // cache first `when` expr
                    collect_dups(&expr.children()[1], current_count, expr_counts, dups);
                }
            }
        } else {
            expr.children().iter().for_each(|child| {
                collect_dups(child, current_count, expr_counts, dups);
            });
        }
    }
    let mut dups = HashSet::new();
    for expr in exprs {
        collect_dups(expr, 1, &expr_counts, &mut dups);
    }

    // generate cached expr ids
    let cached_expr_ids: HashMap<ExprKey, usize> = dups
        .into_iter()
        .enumerate()
        .map(|(id, expr)| (expr, id))
        .collect();

    // transform all exprs with CachedExpr using dup_exprs
    fn transform(
        expr: PhysicalExprRef,
        cached_expr_ids: &HashMap<ExprKey, usize>,
        cache: &Cache,
    ) -> Result<PhysicalExprRef> {
        // ignore trivial leaf exprs
        if matches!(downcast_any_dyn!(expr, NoOp), Ok(_))
            || matches!(downcast_any_dyn!(expr, Column), Ok(_))
            || matches!(downcast_any_dyn!(expr, Literal), Ok(_))
        {
            return Ok(expr);
        }

        // get cache id if exists of current expr
        let expr_key = ExprKey(expr.clone());
        let current_cache_id = cached_expr_ids.get(&expr_key).cloned();

        // transform children
        let transformed_expr = if matches!(downcast_any_dyn!(expr, CaseExpr), Ok(_))
            || matches!(downcast_any_dyn!(expr, SCAndExpr), Ok(_))
            || matches!(downcast_any_dyn!(expr, SCOrExpr), Ok(_))
            || matches!(downcast_any_dyn!(expr, BinaryExpr), Ok(e) if e.op() == &Operator::And)
            || matches!(downcast_any_dyn!(expr, BinaryExpr), Ok(e) if e.op() == &Operator::Or)
        {
            // short circuiting expression - only first child can be cached
            // first `when` expr can also be cached
            let mut children = expr
                .children()
                .iter()
                .map(|&child| child.clone())
                .collect::<Vec<_>>();
            children[0] = transform(children[0].clone(), cached_expr_ids, cache)?;

            if let Some(case_expr) = expr.downcast_ref::<CaseExpr>()
                && children.len() >= 2
                && case_expr.expr().is_some()
            {
                // cache first `when` expr
                children[1] = transform(children[1].clone(), cached_expr_ids, cache)?;
            }
            expr.clone().with_new_children(children)?
        } else {
            expr.clone().with_new_children(
                expr.children()
                    .into_iter()
                    .map(|child| transform(child.clone(), cached_expr_ids, cache))
                    .collect::<Result<_>>()?,
            )?
        };

        Ok(if let Some(cache_id) = current_cache_id {
            Arc::new(CachedExpr {
                cache: cache.clone(),
                id: cache_id,
                orig_expr: transformed_expr,
            })
        } else {
            transformed_expr
        })
    }

    let cache = Cache::new(cached_expr_ids.len());
    let transformed_exprs = exprs
        .iter()
        .map(|expr| transform(expr.clone(), &cached_expr_ids, &cache))
        .collect::<Result<_>>()?;
    Ok((transformed_exprs, cache))
}

fn is_dynamic_map(expr: &PhysicalExprRef) -> bool {
    expr.downcast_ref::<GetMapValueExpr>()
        .is_some_and(GetMapValueExpr::is_dynamic)
}

fn contains_dynamic_map(expr: &PhysicalExprRef) -> bool {
    is_dynamic_map(expr) || expr.children().into_iter().any(contains_dynamic_map)
}

fn is_leaf(expr: &PhysicalExprRef) -> bool {
    expr.is::<Column>() || expr.is::<Literal>() || expr.is::<NoOp>()
}

// A key for a nullable map sees only its valid rows, possibly after a CASE
// guard. The same input column and guard select the same rows in the same
// order.
#[derive(Clone, Default, Eq, Hash, PartialEq)]
struct RowSelection {
    after_when: Option<ExprKey>,
    valid_map: Option<usize>,
}

type CacheKey = (ExprKey, RowSelection);

#[derive(Clone, Copy, Eq, PartialEq)]
enum MapReuse {
    Disabled,
    Lookups,
    LookupsAndKeys,
}

// These operators use PhysicalExpr's default selected evaluation. Binary AND/OR
// are handled separately below because their right operand may receive fewer
// rows.
fn supports_key_selection(expr: &PhysicalExprRef) -> bool {
    expr.is::<CastExpr>()
        || expr.is::<TryCastExpr>()
        || expr.is::<BinaryExpr>()
        || expr.is::<ScalarFunctionExpr>()
        || expr.is::<SparkUDFWrapperExpr>()
}

fn cacheable_children<'a>(
    expr: &'a PhysicalExprRef,
    selection: &RowSelection,
    guarded_reuse: MapReuse,
) -> Vec<(usize, &'a PhysicalExprRef, RowSelection)> {
    let children = expr.children();
    let mut selected_child = None;
    let prefix = if let Some(map) = expr
        .downcast_ref::<GetMapValueExpr>()
        .filter(|m| m.is_dynamic())
    {
        if guarded_reuse == MapReuse::LookupsAndKeys
            && selection.valid_map.is_none()
            && supports_key_selection(children[1])
            && let Some(column) = map.arg().downcast_ref::<Column>()
        {
            selected_child = Some((
                1,
                RowSelection {
                    after_when: selection.after_when.clone(),
                    valid_map: Some(column.index()),
                },
            ));
        }
        1
    } else if let Some(case) = expr.downcast_ref::<CaseExpr>() {
        if guarded_reuse != MapReuse::Disabled
            && selection.after_when.is_none()
            && selection.valid_map.is_none()
            && case.expr().is_none()
            && case.when_then_expr().len() >= 2
        {
            let first = &case.when_then_expr()[0].0;
            if let Some(eq) = first.downcast_ref::<BinaryExpr>()
                && eq.op() == &Operator::Eq
                && eq.left().is::<Column>()
                && eq.right().is::<Literal>()
            {
                selected_child = Some((
                    2,
                    RowSelection {
                        after_when: Some(ExprKey(first.clone())),
                        valid_map: None,
                    },
                ));
            }
        }
        // Only the base (simple CASE) or the first WHEN (searched CASE) sees all rows.
        1
    } else if expr.is::<SCAndExpr>()
        || expr.is::<SCOrExpr>()
        || expr
            .downcast_ref::<BinaryExpr>()
            .is_some_and(|e| matches!(e.op(), Operator::And | Operator::Or))
    {
        1
    } else if selection.valid_map.is_some() && !supports_key_selection(expr) {
        // Only descend through key operators known to evaluate children on the same
        // rows.
        0
    } else {
        children.len()
    };
    children
        .into_iter()
        .enumerate()
        .filter_map(|(i, child)| {
            if i < prefix {
                Some((i, child, selection.clone()))
            } else {
                selected_child
                    .as_ref()
                    .filter(|(index, _)| i == *index)
                    .map(|(_, selected)| (i, child, selected.clone()))
            }
        })
        .collect()
}

fn cache_dynamic_map_exprs(
    exprs: &[PhysicalExprRef],
    num_filters: usize,
    reuse: MapReuse,
) -> Result<(Vec<PhysicalExprRef>, Cache)> {
    fn count(
        expr: &PhysicalExprRef,
        selection: &RowSelection,
        guarded_reuse: MapReuse,
        counts: &mut HashMap<CacheKey, usize>,
    ) {
        if is_leaf(expr) {
            return;
        }
        *counts
            .entry((ExprKey(expr.clone()), selection.clone()))
            .or_default() += 1;
        for (_, child, child_selection) in cacheable_children(expr, selection, guarded_reuse) {
            count(child, &child_selection, guarded_reuse, counts);
        }
    }

    struct Rewriter {
        counts: HashMap<CacheKey, usize>,
        slots: HashMap<CacheKey, usize>,
        cache: Cache,
        reuse_dynamic_maps: bool,
    }
    impl Rewriter {
        fn transform(
            &mut self,
            expr: &PhysicalExprRef,
            selection: &RowSelection,
            guarded_reuse: MapReuse,
            parent_count: usize,
        ) -> Result<PhysicalExprRef> {
            if is_leaf(expr) {
                return Ok(expr.clone());
            }
            let key = (ExprKey(expr.clone()), selection.clone());
            let occurrences = self.counts.get(&key).copied().unwrap_or(1);
            let contains_map = occurrences > 1 && contains_dynamic_map(expr);
            let disabled = !self.reuse_dynamic_maps && contains_map;
            let eligible = !disabled
                && occurrences > parent_count
                && (selection.after_when.is_none()
                    || selection.valid_map.is_some()
                    || is_dynamic_map(expr))
                && ((selection.valid_map.is_none() && !contains_map) || !is_volatile(expr));
            let mut children: Vec<_> = expr.children().into_iter().cloned().collect();
            let paths = cacheable_children(expr, selection, guarded_reuse);
            let opaque_key = selection.valid_map.is_some() && paths.is_empty();
            for (i, child, child_selection) in paths {
                // A CASE branch can share its map even when an enclosing expression
                // is ineligible. Within a map key, only cache additional repetitions.
                let parent = if (child_selection.after_when.is_some()
                    && child_selection.valid_map.is_none())
                    || disabled
                {
                    1
                } else {
                    occurrences
                };
                children[i] = self.transform(child, &child_selection, guarded_reuse, parent)?;
            }
            let expr = if opaque_key {
                expr.clone()
            } else {
                expr.clone().with_new_children(children)?
            };
            if eligible {
                let next = self.slots.len();
                let id = *self.slots.entry(key).or_insert(next);
                Ok(Arc::new(CachedExpr {
                    cache: self.cache.clone(),
                    id,
                    orig_expr: expr,
                }))
            } else {
                Ok(expr)
            }
        }
    }

    let guarded_reuse = |index| {
        if index >= num_filters {
            reuse
        } else {
            MapReuse::Disabled
        }
    };
    let mut counts = HashMap::new();
    for (index, expr) in exprs.iter().enumerate() {
        // Filter evaluation can change selection between predicates. Guarded
        // slots are populated only after the last filter, inside the projection.
        count(
            expr,
            &RowSelection::default(),
            guarded_reuse(index),
            &mut counts,
        );
    }
    let mut rewriter = Rewriter {
        counts,
        slots: HashMap::new(),
        cache: Cache::new(0),
        reuse_dynamic_maps: reuse != MapReuse::Disabled,
    };
    let mut result = Vec::with_capacity(exprs.len());
    for (index, expr) in exprs.iter().enumerate() {
        result.push(rewriter.transform(expr, &RowSelection::default(), guarded_reuse(index), 1)?);
    }
    rewriter
        .cache
        .values
        .lock()
        .resize(rewriter.slots.len(), None);
    Ok((result, rewriter.cache))
}

/// A physical expr wrapper to use in HashSet/HashMap
#[derive(Clone, Debug, Hash)]
struct ExprKey(PhysicalExprRef);

impl PartialEq for ExprKey {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_ref().eq(other.0.as_ref())
    }
}

impl Eq for ExprKey {}

/// A physical expr wrapper which supports caching when evaluated more than once
#[derive(Clone)]
struct CachedExpr {
    cache: Cache,
    id: usize,
    orig_expr: PhysicalExprRef,
}

impl Display for CachedExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl Debug for CachedExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cached(")?;
        std::fmt::Debug::fmt(&self.orig_expr, f)?;
        write!(f, ")")?;
        Ok(())
    }
}

impl PartialEq for CachedExpr {
    fn eq(&self, other: &Self) -> bool {
        other.id == self.id
    }
}

impl Eq for CachedExpr {}

impl Hash for CachedExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl PhysicalExpr for CachedExpr {
    fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
        self.orig_expr.data_type(input_schema)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        self.orig_expr.nullable(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.cache.get(self.id, || self.orig_expr.evaluate(batch))
    }

    fn evaluate_selection(
        &self,
        batch: &RecordBatch,
        selection: &BooleanArray,
    ) -> Result<ColumnarValue> {
        if selection.true_count() == selection.len() {
            return self.evaluate(batch);
        }
        let _scope = self.cache.disable();
        if selection.true_count() == 0 {
            return Ok(ColumnarValue::Array(arrow::array::new_null_array(
                &self.data_type(batch.schema_ref())?,
                batch.num_rows(),
            )));
        }
        let input = filter_record_batch(batch, selection)?;
        match self.orig_expr.evaluate(&input)? {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(
                if let Some(uda) = array.as_any().downcast_ref::<UserDefinedArray>() {
                    Arc::new(uda.scatter(selection)?)
                } else {
                    scatter(selection, array.as_ref())?
                },
            )),
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => {
                Ok(ColumnarValue::Array(Arc::new(selection.clone())))
            }
            ColumnarValue::Scalar(ScalarValue::Boolean(None)) => Ok(ColumnarValue::Array(
                Arc::new(BooleanArray::from(vec![None; batch.num_rows()])),
            )),
            scalar => Ok(scalar),
        }
    }

    fn children(&self) -> Vec<&PhysicalExprRef> {
        self.orig_expr.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        Ok(Arc::new(Self {
            cache: self.cache.clone(),
            id: self.id,
            orig_expr: self.orig_expr.clone().with_new_children(children)?,
        }))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "fmt_sql not used")
    }
}

/// A struct holding all evaluated values of cacheable expressions
#[derive(Clone)]
struct Cache {
    values: Arc<Mutex<Vec<Option<ColumnarValue>>>>,
    disabled: Arc<AtomicUsize>,
}

struct CacheReset<'a>(&'a Cache);

impl Drop for CacheReset<'_> {
    fn drop(&mut self) {
        self.0.reset();
    }
}

struct CacheDisabled<'a>(&'a Cache);

impl Drop for CacheDisabled<'_> {
    fn drop(&mut self) {
        self.0.disabled.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Cache {
    fn new(len: usize) -> Self {
        Self {
            values: Arc::new(Mutex::new(vec![None; len])),
            disabled: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn with<T>(&self, func: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        self.reset();
        let _scope = CacheReset(self);
        func(self)
    }

    fn disable(&self) -> CacheDisabled<'_> {
        self.disabled.fetch_add(1, Ordering::Relaxed);
        CacheDisabled(self)
    }

    fn get(
        &self,
        id: usize,
        evaluate_on_vacant: impl Fn() -> Result<ColumnarValue>,
    ) -> Result<ColumnarValue> {
        if self.disabled.load(Ordering::Relaxed) != 0 {
            return evaluate_on_vacant();
        }
        if let Some(cached) = &self.values.lock()[id] {
            return Ok(cached.clone());
        }
        let cached = evaluate_on_vacant()?;
        self.values.lock()[id] = Some(cached.clone());
        Ok(cached)
    }

    fn update_all(
        &self,
        on_update: impl Fn(Option<ColumnarValue>) -> Result<Option<ColumnarValue>>,
    ) -> Result<()> {
        let current_values = self.values.lock().clone();
        let updated_values = current_values
            .into_iter()
            .map(|value| on_update(value))
            .collect::<Result<_>>()?;
        *self.values.lock() = updated_values;
        Ok(())
    }

    fn reset(&self) {
        self.values.lock().fill(None);
    }
}

/// A enum that represents filter result
pub enum FilterStat {
    AllRetained,
    AllFiltered,
    Some(BooleanArray),
}

/// Get pruned expr with minimal set of input columns
fn prune_expr_cols(expr: &PhysicalExprRef) -> (PhysicalExprRef, Vec<usize>) {
    let used_cols: Rc<RefCell<HashMap<usize, usize>>> = Rc::new(RefCell::default());

    let transformed = expr
        .clone()
        .transform(&|expr: PhysicalExprRef| {
            if let Some(col) = expr.downcast_ref::<Column>() {
                let used_cols = used_cols.clone();
                let mut used_cols_ref = used_cols.borrow_mut();
                let new_idx = used_cols_ref.len();

                let mapped_idx = *used_cols_ref.entry(col.index()).or_insert(new_idx);
                let mapped_col: PhysicalExprRef = Arc::new(Column::new(col.name(), mapped_idx));
                Ok(Transformed::yes(mapped_col))
            } else {
                Ok(Transformed::yes(expr))
            }
        })
        .expect("expr transform failed")
        .data;

    let mapped_cols: Vec<usize> = used_cols
        .take()
        .into_iter()
        .sorted_by_key(|(_orig_idx, mapped_idx)| *mapped_idx)
        .map(|(orig_idx, _mapped_idx)| orig_idx)
        .collect();
    (transformed, mapped_cols)
}

/// Execute one filter predicate expr on a record batch with existed FilterStat
fn filter_one_pred(batch: &RecordBatch, pruned_pred_expr: &PhysicalExprRef) -> Result<FilterStat> {
    let pred_ret = pruned_pred_expr.evaluate(batch)?;

    match pred_ret {
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => Ok(FilterStat::AllRetained),
        ColumnarValue::Scalar(_) => Ok(FilterStat::AllFiltered),
        ColumnarValue::Array(new_selected) => {
            let mut new_selected = as_boolean_array(&new_selected)?.clone();
            if new_selected.null_count() > 0 {
                new_selected = prep_null_mask_filter(&new_selected);
            }
            if new_selected.true_count() == new_selected.len() {
                return Ok(FilterStat::AllRetained);
            }
            Ok(match new_selected.true_count() {
                0 => FilterStat::AllFiltered,
                count if count == new_selected.len() => FilterStat::AllRetained,
                _ => FilterStat::Some(new_selected),
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{array::Int32Array, datatypes::Field};
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn batch() -> Result<RecordBatch> {
        Ok(RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![0, 1, 2, 3]))],
        )?)
    }

    fn increment() -> PhysicalExprRef {
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("v", 0)),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ))
    }

    #[derive(Debug, Clone, Eq, Hash)]
    struct FallibleExpr {
        child: PhysicalExprRef,
        mode: usize,
    }

    impl PartialEq for FallibleExpr {
        fn eq(&self, other: &Self) -> bool {
            self.mode == other.mode && self.child.as_ref().eq(other.child.as_ref())
        }
    }

    impl Display for FallibleExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "fallible")
        }
    }

    impl PhysicalExpr for FallibleExpr {
        fn data_type(&self, _: &Schema) -> Result<DataType> {
            Ok(DataType::Boolean)
        }
        fn nullable(&self, _: &Schema) -> Result<bool> {
            Ok(false)
        }
        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            self.child.evaluate(batch)?;
            let value = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("i32")
                .value(0);
            if value == 0 {
                if self.mode == 1 {
                    std::panic::resume_unwind(Box::new("expression panic"));
                }
                return Err(datafusion::common::DataFusionError::Execution(
                    "expression error".to_owned(),
                ));
            }
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
        }
        fn children(&self) -> Vec<&PhysicalExprRef> {
            vec![&self.child]
        }
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<PhysicalExprRef>,
        ) -> Result<PhysicalExprRef> {
            Ok(Arc::new(Self {
                child: children[0].clone(),
                mode: self.mode,
            }))
        }
        fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "fallible")
        }
    }

    #[test]
    fn evaluator_releases_results_after_expression_error_and_panic() -> Result<()> {
        let first = batch()?;
        let second = RecordBatch::try_new(
            first.schema(),
            vec![Arc::new(Int32Array::from(vec![10, 11, 12, 13]))],
        )?;
        for mode in [0, 1] {
            let predicate: PhysicalExprRef = Arc::new(BinaryExpr::new(
                increment(),
                Operator::Gt,
                Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
            ));
            let evaluator = CachedExprsEvaluator::try_new(
                vec![
                    predicate,
                    Arc::new(FallibleExpr {
                        child: increment(),
                        mode,
                    }),
                ],
                vec![increment()],
                first.schema(),
            )?;
            let failed = catch_unwind(AssertUnwindSafe(|| evaluator.filter_project(&first)));
            if mode == 0 {
                assert!(failed.expect("error not panic").is_err());
            } else {
                assert!(failed.is_err());
            }
            assert!(evaluator.cache.values.lock().iter().all(Option::is_none));
            assert_eq!(
                evaluator.filter_project(&second)?.column(0).as_ref(),
                &Int32Array::from(vec![11, 12, 13, 14])
            );
        }
        Ok(())
    }

    #[test]
    fn selection_cache_isolates_subtrees_and_restores_after_unwind() -> Result<()> {
        let batch = batch()?;
        let cache = Cache::new(2);
        let inner: PhysicalExprRef = Arc::new(CachedExpr {
            cache: cache.clone(),
            id: 0,
            orig_expr: increment(),
        });
        let outer = CachedExpr {
            cache: cache.clone(),
            id: 1,
            orig_expr: Arc::new(BinaryExpr::new(
                inner,
                Operator::Plus,
                Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            )),
        };
        cache.with(|_| {
            for warm in [false, true] {
                cache.reset();
                if warm {
                    outer.evaluate(&batch)?;
                }
                for mask in [
                    vec![true, false, true, false],
                    vec![false; 4],
                    vec![true; 4],
                ] {
                    let mask = BooleanArray::from(mask);
                    let selected = outer.evaluate_selection(&batch, &mask)?.into_array(4)?;
                    let expected = if mask.true_count() == 4 {
                        Int32Array::from(vec![Some(2), Some(3), Some(4), Some(5)])
                    } else {
                        Int32Array::from_iter(
                            mask.iter()
                                .enumerate()
                                .map(|(i, keep)| (keep == Some(true)).then_some(i as i32 + 2)),
                        )
                    };
                    assert_eq!(selected.as_ref(), &expected);
                    assert_eq!(
                        outer.evaluate(&batch)?.into_array(4)?.as_ref(),
                        &Int32Array::from(vec![2, 3, 4, 5])
                    );
                }
            }
            Ok(())
        })?;
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _: Result<()> = cache.with(|_| {
                    outer.evaluate(&batch)?;
                    let _disabled = cache.disable();
                    std::panic::resume_unwind(Box::new("scope unwind"));
                });
            }))
            .is_err()
        );
        assert_eq!(cache.disabled.load(Ordering::Relaxed), 0);
        assert!(cache.values.lock().iter().all(Option::is_none));
        let error: Result<()> = cache.with(|_| {
            outer.evaluate(&batch)?;
            let _disabled = cache.disable();
            Err(datafusion::common::DataFusionError::Execution(
                "scope error".to_owned(),
            ))
        });
        assert!(error.is_err());
        assert_eq!(cache.disabled.load(Ordering::Relaxed), 0);
        assert!(cache.values.lock().iter().all(Option::is_none));
        Ok(())
    }

    #[test]
    fn computed_cse_wrappers_and_lazy_domains() -> Result<()> {
        let batch = batch()?;
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("a", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ],
            HashMap::from([("test".to_owned(), "metadata".to_owned())]),
        ));
        for filtered in [false, true] {
            let filters = if filtered {
                vec![Arc::new(BinaryExpr::new(
                    increment(),
                    Operator::Gt,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
                )) as PhysicalExprRef]
            } else {
                vec![]
            };
            let evaluator = CachedExprsEvaluator::try_new(
                filters,
                vec![increment(), increment()],
                schema.clone(),
            )?;
            let plain: LazyBatchRef = Arc::new(batch.clone());
            let indexed = plain.take(None, &arrow::array::Int32Array::from(vec![3, 0, 2, 1]))?;
            let composite = super::super::lazy::concat_batches(
                batch.schema(),
                &[plain.clone(), indexed.clone()],
            )?;
            let selected = plain.filter(&BooleanArray::from(vec![true, false, true, true]))?;
            for input in [plain, indexed, composite, selected] {
                for _ in 0..2 {
                    let output = evaluator.evaluate_optimized(input.as_ref())?;
                    let a = output.get_column(0)?.materialize()?;
                    let b = output.get_column(1)?.materialize()?;
                    assert!(Arc::ptr_eq(&a, &b));
                    assert_eq!(output.schema(), schema);
                    assert_eq!(
                        output.materialize()?,
                        evaluator.filter_project(&input.materialize()?)?
                    );
                    assert_eq!(
                        evaluator.filter(&input.materialize()?)?.schema(),
                        batch.schema()
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn false_filters_do_not_evaluate_fallible_projections_or_predicates() -> Result<()> {
        let batch = batch()?;
        let division: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            Operator::Divide,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let later: PhysicalExprRef = Arc::new(BinaryExpr::new(
            division.clone(),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let evaluator = CachedExprsEvaluator::try_new(
            vec![
                Arc::new(Literal::new(ScalarValue::Boolean(Some(false)))),
                later,
            ],
            vec![division],
            batch.schema(),
        )?;
        assert_eq!(evaluator.filter_project(&batch)?.num_rows(), 0);
        assert_eq!(evaluator.filter(&batch)?.num_rows(), 0);
        Ok(())
    }

    #[test]
    fn short_circuit_projections_match_uncached_selection() -> Result<()> {
        let batch = batch()?;
        let positive: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("v", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let zero: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("v", 0)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let division: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(BinaryExpr::new(
                Arc::new(Literal::new(ScalarValue::Int32(Some(12)))),
                Operator::Divide,
                Arc::new(Column::new("v", 0)),
            )),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Boolean, false),
            Field::new("b", DataType::Boolean, false),
        ]));
        for expr in [
            Arc::new(SCAndExpr::new(positive, division.clone())) as PhysicalExprRef,
            Arc::new(SCOrExpr::new(zero, division)) as PhysicalExprRef,
        ] {
            let expected = expr.evaluate(&batch)?.into_array(4)?;
            let evaluator =
                CachedExprsEvaluator::try_new(vec![], vec![expr.clone(), expr], schema.clone())?;
            let result = evaluator.filter_project(&batch)?;
            assert_eq!(result.column(0).as_ref(), expected.as_ref());
            assert!(Arc::ptr_eq(result.column(0), result.column(1)));
        }
        Ok(())
    }

    #[test]
    fn case_subset_does_not_reuse_full_domain_cache() -> Result<()> {
        let batch = batch()?;
        let condition: PhysicalExprRef = Arc::new(BinaryExpr::new(
            increment(),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(2)))),
        ));
        let case: PhysicalExprRef = Arc::new(CaseExpr::try_new(
            None,
            vec![(condition.clone(), increment())],
            Some(Arc::new(Literal::new(ScalarValue::Int32(Some(9))))),
        )?);
        let schema = Arc::new(Schema::new(vec![
            Field::new("case", DataType::Int32, false),
            Field::new("inc", DataType::Int32, false),
        ]));
        let evaluator = CachedExprsEvaluator::try_new(vec![], vec![case, increment()], schema)?;
        assert_eq!(
            evaluator.filter_project(&batch)?.column(0).as_ref(),
            &Int32Array::from(vec![9, 9, 3, 4])
        );
        Ok(())
    }

    #[test]
    fn filtered_fused_fields_keep_output_order_and_nulls() -> Result<()> {
        use arrow::array::{Int64Array, StructArray};

        let x = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
        let y = Arc::new(Int32Array::from(vec![None, Some(4), Some(5)])) as ArrayRef;
        // A struct input stands in for the Arrow batch returned by the JVM.
        let returned = StructArray::from(vec![
            (Arc::new(Field::new("x", DataType::Int32, false)), x.clone()),
            (Arc::new(Field::new("y", DataType::Int32, true)), y),
        ]);
        let batch = RecordBatch::try_from_iter(vec![
            ("direct", x),
            ("returned", Arc::new(returned) as ArrayRef),
            (
                "keep",
                Arc::new(BooleanArray::from(vec![true, false, true])) as ArrayRef,
            ),
        ])?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("direct", DataType::Int32, false),
            Field::new("y", DataType::Int32, true),
            Field::new("widened_x", DataType::Int64, false),
            Field::new("y_again", DataType::Int32, true),
        ]));
        let mut evaluator = CachedExprsEvaluator::try_new(
            vec![Arc::new(Column::new("keep", 2))],
            vec![
                Arc::new(Column::new("direct", 0)),
                Arc::new(Column::new("returned", 1)),
            ],
            schema.clone(),
        )?;
        evaluator.fused_outputs = vec![FusedOutput {
            expr_index: 1,
            ordinals: vec![1, 0, 1],
        }];
        let out = evaluator.filter_project(&batch)?;
        assert_eq!(out.schema(), schema);
        assert_eq!(out.column(0).as_ref(), &Int32Array::from(vec![1, 3]));
        assert_eq!(
            out.column(1).as_ref(),
            &Int32Array::from(vec![None, Some(5)])
        );
        assert_eq!(out.column(2).as_ref(), &Int64Array::from(vec![1, 3]));
        assert!(Arc::ptr_eq(out.column(1), out.column(3)));
        assert_eq!(evaluator.filter(&batch)?.num_columns(), 3);
        Ok(())
    }

    fn fallback(id: u8, field_budget: u32) -> PhysicalExprRef {
        Arc::new(
            SparkUDFWrapperExpr::try_new(
                vec![id],
                DataType::Int64,
                false,
                vec![Arc::new(Column::new("x", 0))],
                format!("f{id}(x)"),
            )
            .expect("scalar fallback")
            .with_fusion_options(field_budget, true),
        )
    }

    #[test]
    fn map_lookup_reuse_preserves_fallback_fusion() -> Result<()> {
        let lookup: PhysicalExprRef = Arc::new(GetMapValueExpr::with_key_expr(
            Arc::new(Column::new("m", 1)),
            Arc::new(Column::new("k", 2)),
        ));
        let projections = vec![lookup.clone(), fallback(0, 3), fallback(1, 3), lookup];
        let output_schema = Arc::new(Schema::new(
            ["first", "a", "b", "last"]
                .map(|name| arrow::datatypes::Field::new(name, DataType::Int64, true))
                .to_vec(),
        ));
        for reuse in [true, false] {
            let evaluator = CachedExprsEvaluator::try_new_with_map_lookup_reuse(
                vec![],
                projections.clone(),
                output_schema.clone(),
                reuse,
            )?;
            let outputs = &evaluator.transformed_projection_exprs;
            assert_eq!(outputs.len(), 3);
            assert_eq!(evaluator.fused_outputs.len(), 1);
            assert_eq!(evaluator.fused_outputs[0].expr_index, 1);
            assert_eq!(evaluator.fused_outputs[0].ordinals, [0, 1]);
            for index in [0, 2] {
                assert_eq!(outputs[index].0.is::<CachedExpr>(), reuse);
            }
        }
        Ok(())
    }

    #[test]
    fn eligible_outputs_share_one_kernel_in_requested_order() -> Result<()> {
        let a = fallback(0, 3);
        let b = fallback(1, 3);
        let scalar_only = fallback(2, 0);
        let schema = Arc::new(Schema::new(
            (0..5)
                .map(|i| arrow::datatypes::Field::new(i.to_string(), DataType::Int64, false))
                .collect::<Vec<_>>(),
        ));
        let evaluator = CachedExprsEvaluator::try_new(
            vec![],
            vec![b.clone(), a.clone(), b, scalar_only.clone(), a],
            schema,
        )?;
        let outputs = &evaluator.transformed_projection_exprs;
        assert_eq!(outputs.len(), 3);
        assert_eq!(evaluator.fused_outputs.len(), 1);
        let group = &evaluator.fused_outputs[0];
        assert_eq!(group.expr_index, 0);
        assert_eq!(group.ordinals, [0, 1, 0]);
        assert!(matches!(
            outputs[0].0.data_type(&Schema::empty())?,
            DataType::Struct(_)
        ));
        assert!(outputs[1].0.as_ref().eq(scalar_only.as_ref()));
        assert!(outputs[2].0.downcast_ref::<SparkUDFWrapperExpr>().is_some());
        Ok(())
    }
}
