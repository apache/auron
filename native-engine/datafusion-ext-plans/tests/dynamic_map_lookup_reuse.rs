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
    fmt::{Display, Formatter},
    hash::{Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use arrow::{
    array::{ArrayRef, BooleanArray, Int32Array, Int32Builder, MapArray, MapBuilder, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use datafusion::{
    common::Result,
    execution::TaskContext,
    logical_expr::{ColumnarValue, Operator},
    physical_expr::{
        PhysicalExpr, PhysicalExprRef,
        expressions::{BinaryExpr, CaseExpr, CastExpr, Column, IsNotNullExpr, Literal},
    },
    physical_plan::{ExecutionPlan, common::collect, test::TestMemoryExec},
};
use datafusion_ext_exprs::get_map_value::GetMapValueExpr;
use datafusion_ext_plans::{
    common::{cached_exprs_evaluator::CachedExprsEvaluator, lazy::materialize_stream},
    filter_exec::FilterExec,
    project_exec::ProjectExec,
};

#[derive(Debug, Clone)]
struct CountedExpr {
    expr: PhysicalExprRef,
    calls: Arc<AtomicUsize>,
    volatile: bool,
}

impl PartialEq for CountedExpr {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.calls, &other.calls)
            && self.expr.eq(&other.expr)
            && self.volatile == other.volatile
    }
}

impl Eq for CountedExpr {}

impl Hash for CountedExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.calls).hash(state);
        self.expr.hash(state);
        self.volatile.hash(state);
    }
}

impl Display for CountedExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountedExpr({})", self.expr)
    }
}

impl PhysicalExpr for CountedExpr {
    fn data_type(&self, schema: &Schema) -> Result<DataType> {
        self.expr.data_type(schema)
    }

    fn nullable(&self, schema: &Schema) -> Result<bool> {
        self.expr.nullable(schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.expr.evaluate(batch)
    }

    fn is_volatile_node(&self) -> bool {
        self.volatile
    }

    fn children(&self) -> Vec<&PhysicalExprRef> {
        vec![&self.expr]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        Ok(Arc::new(Self {
            expr: children[0].clone(),
            calls: self.calls.clone(),
            volatile: self.volatile,
        }))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

#[test]
fn dynamic_map_lookup_reuse_respects_case_selections() -> Result<()> {
    let values = StringArray::from(vec![
        Some("0"),
        Some("1"),
        Some("0"),
        None,
        Some("0"),
        Some("2"),
    ]);
    let maps = MapArray::new_from_strings(
        vec!["k", "k", "k", "k", "k", "k"].into_iter(),
        &values,
        &[0, 1, 2, 3, 4, 5, 6],
    )?;
    let batch = RecordBatch::try_from_iter(vec![
        ("maps", Arc::new(maps) as ArrayRef),
        (
            "key",
            Arc::new(StringArray::from(vec!["k", "k", "missing", "k", "k", "k"])),
        ),
        (
            "product",
            Arc::new(StringArray::from(vec![
                Some("A"),
                Some("B"),
                None,
                Some("A"),
                Some("B"),
                None,
            ])),
        ),
        (
            "keep",
            Arc::new(BooleanArray::from(vec![
                true, true, true, true, true, false,
            ])),
        ),
    ])?;
    let calls = Arc::new(AtomicUsize::default());
    let lookup: PhysicalExprRef = Arc::new(GetMapValueExpr::with_key_expr(
        Arc::new(Column::new("maps", 0)),
        Arc::new(CountedExpr {
            expr: Arc::new(Column::new("key", 1)),
            calls: calls.clone(),
            volatile: false,
        }),
    ));
    let lit = |val: i32| Arc::new(Literal::new(val.into())) as PhysicalExprRef;
    let mut exprs = Vec::new();
    for guard in [None, Some("A"), Some("B")] {
        for condition in [
            Arc::new(IsNotNullExpr::new(lookup.clone())) as PhysicalExprRef,
            Arc::new(BinaryExpr::new(
                lookup.clone(),
                Operator::Eq,
                Arc::new(Literal::new("0".into())),
            )),
        ] {
            let mut pairs = vec![];
            if let Some(product) = guard {
                let guard: PhysicalExprRef = Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("product", 2)),
                    Operator::Eq,
                    Arc::new(Literal::new(product.into())),
                ));
                pairs.push((guard, lit(-124)));
            }
            pairs.push((condition, lit(1)));
            exprs.push(Arc::new(CaseExpr::try_new(None, pairs, Some(lit(0)))?) as PhysicalExprRef);
        }
    }

    let fields = (0..exprs.len())
        .map(|i| Field::new(format!("flag{i}"), DataType::Int32, false))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let evaluator =
        CachedExprsEvaluator::try_new(vec![Arc::new(Column::new("keep", 3))], exprs, schema)?;
    for (n, input) in [batch.clone(), batch.slice(0, 5)].into_iter().enumerate() {
        let output = evaluator.filter_project(&input)?;
        for (column, expected) in output.columns().iter().zip([
            [1, 1, 0, 0, 1],
            [1, 0, 0, 0, 1],
            [-124, 1, 0, -124, 1],
            [-124, 0, 0, -124, 1],
            [1, -124, 0, 0, -124],
            [1, -124, 0, 0, -124],
        ]) {
            assert_eq!(
                column
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("integer flag")
                    .values(),
                &expected
            );
        }
        assert_eq!(calls.load(Ordering::Relaxed), (n + 1) * 3);
    }
    // In a simple CASE, the first WHEN reads only rows with non-null base.
    let simple_case = Arc::new(CaseExpr::try_new(
        Some(Arc::new(Column::new("product", 2))),
        vec![(lookup.clone(), lit(1))],
        Some(lit(0)),
    )?);
    let selected = vec![simple_case as PhysicalExprRef, lookup.clone(), lookup];
    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Int32, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("v2", DataType::Utf8, true),
    ]));
    calls.store(0, Ordering::Relaxed);
    let evaluator = CachedExprsEvaluator::try_new(vec![], selected, schema)?;
    let output = evaluator.filter_project(&batch)?;
    let expected = StringArray::from(vec![Some("0"), Some("1"), None, None, Some("0"), Some("2")]);
    assert_eq!(
        output.column(1).as_any().downcast_ref::<StringArray>(),
        Some(&expected)
    );
    assert_eq!(
        output.column(2).as_any().downcast_ref::<StringArray>(),
        Some(&expected)
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    Ok(())
}

#[tokio::test]
async fn dynamic_map_lookup_keys_obey_each_maps_null_mask() -> Result<()> {
    let keys = ["a", "b", "c", "d"];
    let values = StringArray::from(vec!["0", "1", "2", "3"]);
    let maps = MapArray::new_from_strings(keys.into_iter(), &values, &[0, 1, 2, 3, 4])?;
    let (field, offsets, entries, _, ordered) = maps.into_parts();
    let masked_map = |validity: Vec<bool>| -> ArrayRef {
        Arc::new(MapArray::new(
            field.clone(),
            offsets.clone(),
            entries.clone(),
            Some(validity.into()),
            ordered,
        ))
    };
    let batch = RecordBatch::try_from_iter(vec![
        ("m1", masked_map(vec![false, true, false, true])),
        ("m2", masked_map(vec![true, false, true, false])),
        ("k", Arc::new(StringArray::from(keys.to_vec()))),
    ])?;
    let calls = Arc::new(AtomicUsize::default());
    let input: Arc<dyn ExecutionPlan> = Arc::new(TestMemoryExec::try_new(
        &[vec![batch.clone()]],
        batch.schema(),
        None,
    )?);
    let filter = Arc::new(FilterExec::try_new(
        vec![Arc::new(IsNotNullExpr::new(Arc::new(Column::new("k", 2))))],
        input.clone(),
    )?);
    for (volatile, expected_calls) in [(false, 2), (true, 3)] {
        let key: PhysicalExprRef = Arc::new(CountedExpr {
            expr: Arc::new(Column::new("k", 2)),
            calls: calls.clone(),
            volatile,
        });
        let lookup = |name, index| {
            Arc::new(GetMapValueExpr::with_key_expr(
                Arc::new(Column::new(name, index)),
                key.clone(),
            )) as PhysicalExprRef
        };
        for child in [input.clone(), filter.clone()] {
            calls.store(0, Ordering::Relaxed);
            let project = ProjectExec::try_new(
                vec![
                    (lookup("m2", 1), "map2".into()),
                    (lookup("m1", 0), "map1".into()),
                ],
                child,
            )?;
            let projected = project.execute_optimized(
                0,
                Arc::new(TaskContext::default()),
                Some(vec![1, 0, 1]),
            )?;
            let batches = collect(materialize_stream(projected)).await?;
            assert_eq!(batches.len(), 1);
            for (column, expected) in batches[0].columns().iter().zip([
                vec![None, Some("1"), None, Some("3")],
                vec![Some("0"), None, Some("2"), None],
                vec![None, Some("1"), None, Some("3")],
            ]) {
                assert_eq!(
                    column
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("string map value"),
                    &StringArray::from(expected)
                );
            }
            assert_eq!(calls.load(Ordering::Relaxed), expected_calls);
        }
    }
    Ok(())
}

#[test]
fn map_key_prefixes_share_only_within_one_row_selection() -> Result<()> {
    let map_column = |valid: [bool; 6]| -> Result<ArrayRef> {
        let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
        for (row, valid) in valid.into_iter().enumerate() {
            for offset in [0, 1] {
                map.keys().append_value(row as i32 + offset);
                map.values().append_value(row as i32 * 10 + offset);
            }
            map.append(valid)?;
        }
        Ok(Arc::new(map.finish()))
    };
    let batch = RecordBatch::try_from_iter(vec![
        (
            "map_a",
            map_column([true, false, true, false, false, true])?,
        ),
        (
            "map_b",
            map_column([false, true, false, true, false, true])?,
        ),
        (
            "key",
            Arc::new(StringArray::from(vec!["0", "1", "2", "3", "bad", "bad"])),
        ),
        (
            "guard",
            Arc::new(StringArray::from(vec!["x", "x", "y", "y", "x", "y"])),
        ),
        (
            "keep",
            Arc::new(BooleanArray::from(vec![
                true, true, true, true, true, false,
            ])),
        ),
    ])?;
    let col = |name, i| Arc::new(Column::new(name, i)) as PhysicalExprRef;
    let lit = |v: i32| Arc::new(Literal::new(v.into())) as PhysicalExprRef;
    let calls = Arc::new(AtomicUsize::default());
    for (volatile, expected_calls) in [(false, 4), (true, 8)] {
        let prefix: PhysicalExprRef = Arc::new(CountedExpr {
            expr: Arc::new(CastExpr::new(col("key", 2), DataType::Int32, None)),
            calls: calls.clone(),
            volatile,
        });
        let mut exprs = Vec::new();
        // The two maps have different masks with the same number of true rows.
        // Each CASE guard selects one of the two valid map_a rows.
        for (map, i, guard) in [
            ("map_a", 0, None),
            ("map_b", 1, None),
            ("map_a", 0, Some("x")),
            ("map_a", 0, Some("y")),
        ] {
            for offset in [0, 1] {
                let key = Arc::new(BinaryExpr::new(prefix.clone(), Operator::Plus, lit(offset)));
                let lookup: PhysicalExprRef =
                    Arc::new(GetMapValueExpr::with_key_expr(col(map, i), key));
                exprs.push(if let Some(guard) = guard {
                    let skip = Arc::new(BinaryExpr::new(
                        col("guard", 3),
                        Operator::Eq,
                        Arc::new(Literal::new(guard.into())),
                    ));
                    Arc::new(CaseExpr::try_new(
                        None,
                        vec![
                            (skip, lit(-1)),
                            (Arc::new(IsNotNullExpr::new(lookup)), lit(1)),
                        ],
                        Some(lit(0)),
                    )?) as PhysicalExprRef
                } else {
                    lookup
                });
            }
        }
        let schema = Arc::new(Schema::new(
            (0..exprs.len())
                .map(|i| Field::new(format!("v{i}"), DataType::Int32, true))
                .collect::<Vec<_>>(),
        ));
        let filters = vec![col("keep", 4)];
        let evaluator = CachedExprsEvaluator::try_new(filters, exprs, schema)?;
        for (n, input) in [batch.clone(), batch.slice(0, 5)].into_iter().enumerate() {
            let out = evaluator.filter_project(&input)?;
            for (array, expected) in out.columns().iter().zip([
                [Some(0), None, Some(20), None, None],
                [Some(1), None, Some(21), None, None],
                [None, Some(10), None, Some(30), None],
                [None, Some(11), None, Some(31), None],
                [Some(-1), Some(-1), Some(1), Some(0), Some(-1)],
                [Some(-1), Some(-1), Some(1), Some(0), Some(-1)],
                [Some(1), Some(0), Some(-1), Some(-1), Some(0)],
                [Some(1), Some(0), Some(-1), Some(-1), Some(0)],
            ]) {
                assert_eq!(
                    array.as_any().downcast_ref::<Int32Array>(),
                    Some(&Int32Array::from_iter(expected))
                );
            }
            assert_eq!(calls.load(Ordering::Relaxed), (n + 1) * expected_calls);
        }
        // A bad key on a selected row must still raise an error.
        let mut columns = batch.columns().to_vec();
        columns[4] = Arc::new(BooleanArray::from(vec![true; 6]));
        let unfiltered = RecordBatch::try_new(batch.schema(), columns)?;
        assert!(evaluator.filter_project(&unfiltered).is_err());
        calls.store(0, Ordering::Relaxed);
    }
    Ok(())
}

#[test]
fn conditional_branches_inside_a_map_key_keep_their_own_rows() -> Result<()> {
    let mut map = MapBuilder::new(None, Int32Builder::new(), Int32Builder::new());
    for row in 0..4 {
        for key in [row, -1] {
            map.keys().append_value(key);
            map.values().append_value(key);
        }
        map.append(row != 3)?;
    }
    let batch = RecordBatch::try_from_iter(vec![
        ("maps", Arc::new(map.finish()) as ArrayRef),
        ("keys", Arc::new(Int32Array::from(vec![0, 1, 2, 3]))),
        (
            "first",
            Arc::new(BooleanArray::from(vec![true, false, false, true])),
        ),
        (
            "second",
            Arc::new(BooleanArray::from(vec![false, true, false, true])),
        ),
    ])?;
    let prefix: PhysicalExprRef = Arc::new(CountedExpr {
        expr: Arc::new(Column::new("keys", 1)),
        calls: Arc::new(AtomicUsize::default()),
        volatile: false,
    });
    let zero: PhysicalExprRef = Arc::new(Literal::new(0.into()));
    let mut exprs = Vec::new();
    for (guard, i) in [("first", 2), ("second", 3)] {
        let guarded = CaseExpr::try_new(
            None,
            vec![(Arc::new(Column::new(guard, i)), prefix.clone())],
            Some(Arc::new(Literal::new((-1).into()))),
        )?;
        let key = BinaryExpr::new(Arc::new(guarded), Operator::Plus, zero.clone());
        exprs.push(Arc::new(GetMapValueExpr::with_key_expr(
            Arc::new(Column::new("maps", 0)),
            Arc::new(key),
        )) as PhysicalExprRef);
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Int32, true),
        Field::new("v2", DataType::Int32, true),
    ]));
    let evaluator = CachedExprsEvaluator::try_new(vec![], exprs, schema)?;
    let results = evaluator.filter_project(&batch)?;
    for (column, expected) in results.columns().iter().zip([
        [Some(0), Some(-1), Some(-1), None],
        [Some(-1), Some(1), Some(-1), None],
    ]) {
        assert_eq!(
            column.as_any().downcast_ref::<Int32Array>(),
            Some(&Int32Array::from_iter(expected))
        );
    }
    Ok(())
}

#[test]
fn dynamic_map_projection_preserves_shared_json_parse() -> Result<()> {
    use datafusion::{common::ScalarValue, physical_expr::ScalarFunctionExpr};
    use datafusion_ext_functions::{create_auron_ext_udf, spark_get_json_object::SparkParseJson};

    let json = StringArray::from(vec![Some(r#"{"a":"yes","b":"no"}"#), Some("invalid"), None]);
    let batch = RecordBatch::try_from_iter([("json", Arc::new(json) as ArrayRef)])?;
    let column: PhysicalExprRef = Arc::new(Column::new("json", 0));
    let function = |udf, args| -> Result<PhysicalExprRef> {
        Ok(Arc::new(ScalarFunctionExpr::try_new(
            udf,
            args,
            batch.schema_ref(),
            Default::default(),
        )?))
    };
    let calls = Arc::new(AtomicUsize::default());
    let parsed: PhysicalExprRef = Arc::new(CountedExpr {
        expr: function(
            Arc::new(SparkParseJson::default().into()),
            vec![column.clone()],
        )?,
        calls: calls.clone(),
        volatile: false,
    });
    let extract_udf = create_auron_ext_udf(
        "Spark_GetParsedJsonObject",
        0,
        vec![DataType::Binary, DataType::Utf8],
        DataType::Utf8,
    )?;
    let extract = |path: &str| {
        function(
            extract_udf.clone(),
            vec![parsed.clone(), Arc::new(Literal::new(path.into()))],
        )
    };
    let map = MapArray::new_from_strings(
        ["invalid"].into_iter(),
        &StringArray::from(vec!["match"]),
        &[0, 1],
    )?;
    let lookup = Arc::new(GetMapValueExpr::with_key_expr(
        Arc::new(Literal::new(ScalarValue::Map(Arc::new(map)))),
        column,
    ));
    let schema = Arc::new(Schema::new(
        ["a", "b", "lookup"]
            .map(|name| Field::new(name, DataType::Utf8, true))
            .to_vec(),
    ));
    let evaluator = CachedExprsEvaluator::try_new(
        vec![],
        vec![extract("$.a")?, extract("$.b")?, lookup],
        schema,
    )?;
    let result = evaluator.filter_project(&batch)?;
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    for (column, expected) in result.columns().iter().zip([
        [Some("yes"), None, None],
        [Some("no"), None, None],
        [None, Some("match"), None],
    ]) {
        assert_eq!(column.as_ref(), &StringArray::from_iter(expected));
    }
    Ok(())
}
