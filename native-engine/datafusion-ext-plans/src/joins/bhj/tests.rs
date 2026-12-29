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
    array::{Int32Array, RecordBatch},
    datatypes::{DataType, Field, Schema},
};
use datafusion::{
    common::Result,
    physical_expr::{PhysicalExprRef, expressions::Column},
    prelude::SessionContext,
};

use crate::joins::join_utils::JoinType;

#[tokio::test]
async fn residual_hash_join_operator_and_spill_parity() -> Result<()> {
    use arrow::array::ArrayRef;
    use auron_memmgr::MemManager;
    use datafusion::{
        common::{JoinSide, ScalarValue},
        logical_expr::Operator,
        physical_expr::expressions::BinaryExpr,
        physical_plan::{
            ExecutionPlan, common::collect, joins::utils::build_join_schema, test::TestMemoryExec,
        },
    };

    use crate::{
        broadcast_join_build_hash_map_exec::BroadcastJoinBuildHashMapExec,
        broadcast_join_exec::BroadcastJoinExec,
        joins::{
            ColumnIndex, JoinFilter as CompactFilter,
            bucketed_group::{BucketGroupBuilder, append_bucket_id_column},
            join_hash_map::{
                create_join_hash_map_with_hashes, join_create_hashes, join_hash_map_schema,
            },
        },
    };
    MemManager::init(1000000);
    let left_rows = [
        (None, Some(10)),
        (Some(1), None),
        (Some(1), Some(20)),
        (Some(2), Some(5)),
        (Some(4), Some(40)),
    ];
    let right_rows = [
        (None, Some(9)),
        (Some(1), Some(15)),
        (Some(1), Some(25)),
        (Some(3), Some(30)),
        (Some(4), Some(0)),
    ];
    let make_batch = |prefix: &str, rows: &[(Option<i32>, Option<i32>)]| {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}k"), DataType::Int32, true),
            Field::new(format!("{prefix}v"), DataType::Int32, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.0))) as ArrayRef,
                Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.1))),
            ],
        )
        .expect("valid test batch")
    };
    let left_batch = make_batch("l", &left_rows);
    let right_batch = make_batch("r", &right_rows);
    let memory = |batch: RecordBatch| -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(TestMemoryExec::try_new(
            &[vec![batch.clone()]],
            batch.schema(),
            None,
        )?))
    };
    let scalar = |v: Option<i32>| ScalarValue::Int32(v).to_string();
    let null_row = vec![scalar(None); 2];
    let row_values = |r: &(Option<i32>, Option<i32>)| vec![scalar(r.0), scalar(r.1)];
    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
        JoinType::Existence,
    ] {
        let schema = if jt == JoinType::Existence {
            Arc::new(Schema::new(
                [
                    left_batch.schema().fields().to_vec(),
                    vec![Arc::new(Field::new("exists", DataType::Boolean, false))],
                ]
                .concat(),
            ))
        } else {
            Arc::new(
                build_join_schema(&left_batch.schema(), &right_batch.schema(), &jt.try_into()?).0,
            )
        };
        let mut expected = vec![];
        let mut right_joined = vec![false; right_rows.len()];
        for l in &left_rows {
            let mut matched = false;
            for (ri, r) in right_rows.iter().enumerate() {
                if l.0.is_some() && l.0 == r.0 && l.1.zip(r.1).is_some_and(|(l, r)| l < r) {
                    matched = true;
                    right_joined[ri] = true;
                    if matches!(
                        jt,
                        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
                    ) {
                        expected.push([row_values(l), row_values(r)].concat());
                    }
                }
            }
            match jt {
                JoinType::Left | JoinType::Full if !matched => {
                    expected.push([row_values(l), null_row.clone()].concat())
                }
                JoinType::LeftSemi if matched => expected.push(row_values(l)),
                JoinType::LeftAnti if !matched => expected.push(row_values(l)),
                JoinType::Existence => expected.push(
                    [
                        row_values(l),
                        vec![ScalarValue::Boolean(Some(matched)).to_string()],
                    ]
                    .concat(),
                ),
                _ => {}
            }
        }
        for (r, matched) in right_rows.iter().zip(right_joined) {
            match jt {
                JoinType::Right | JoinType::Full if !matched => {
                    expected.push([null_row.clone(), row_values(r)].concat())
                }
                JoinType::RightSemi if matched => expected.push(row_values(r)),
                JoinType::RightAnti if !matched => expected.push(row_values(r)),
                _ => {}
            }
        }
        for build_left in [true, false] {
            // compound=true wraps the condition in a top-level AND so the
            // filter is not a recognized primitive comparison and keeps the
            // generic path covered
            for (mode, compound) in (0..4).flat_map(|mode| [false, true].map(|c| (mode, c))) {
                let key = Arc::new(Column::new(if build_left { "lk" } else { "rk" }, 0))
                    as PhysicalExprRef;
                let build_batch = if build_left {
                    left_batch.clone()
                } else {
                    right_batch.clone()
                };
                let built: Arc<dyn ExecutionPlan> = match mode {
                    0 => memory(build_batch)?,
                    1 => Arc::new(BroadcastJoinBuildHashMapExec::new(
                        memory(build_batch)?,
                        vec![key],
                    )),
                    2 => {
                        // simulate a hybrid-join (bucketed hash join)
                        // fallback build output: bucketed-group
                        // hash-map-batches (data + ~TABLE, with the bucket
                        // group id packed into ~TABLE's own metadata),
                        // possibly split into multiple groups. Build groups
                        // require rows to be pre-sorted ascending by
                        // ~BUCKET (mirrors the real build-exec pipeline's
                        // SortExec stage).
                        let bucketed = append_bucket_id_column(
                            build_batch.clone(),
                            std::slice::from_ref(&key),
                            datafusion_ext_commons::spill_num_buckets(),
                        )?;
                        let bucket_col_idx = bucketed.num_columns() - 1;
                        let sort_indices = arrow::compute::sort_to_indices(
                            bucketed.column(bucket_col_idx),
                            None,
                            None,
                        )?;
                        let bucketed = arrow::compute::take_record_batch(&bucketed, &sort_indices)?;
                        let mut group_builder =
                            BucketGroupBuilder::new(0, vec![key], build_batch.schema());
                        let mut group_batches = group_builder.push(bucketed)?;
                        group_batches.extend(group_builder.finish()?);
                        let hash_map_schema = join_hash_map_schema(&build_batch.schema());
                        Arc::new(TestMemoryExec::try_new(
                            &[group_batches],
                            hash_map_schema,
                            None,
                        )?)
                    }
                    3 => {
                        let key_columns = vec![build_batch.column(0).clone()];
                        let hashes = join_create_hashes(build_batch.num_rows(), &key_columns);
                        let map = create_join_hash_map_with_hashes(
                            build_batch.clone(),
                            key_columns,
                            hashes,
                        )?;
                        assert!(!map.exact_key_matches());
                        let batches = map.to_hash_map_batches(None)?;
                        Arc::new(TestMemoryExec::try_new(
                            &[batches],
                            join_hash_map_schema(&build_batch.schema()),
                            None,
                        )?)
                    }
                    _ => unreachable!(),
                };
                let (left, right) = if build_left {
                    (built, memory(right_batch.clone())?)
                } else {
                    (memory(left_batch.clone())?, built)
                };
                let filter = CompactFilter {
                    expression: {
                        let compare: PhysicalExprRef = Arc::new(BinaryExpr::new(
                            Arc::new(Column::new("lv", 1)),
                            Operator::Lt,
                            Arc::new(Column::new("rv", 0)),
                        ));
                        match compound {
                            true => {
                                Arc::new(BinaryExpr::new(compare.clone(), Operator::And, compare))
                                    as PhysicalExprRef
                            }
                            false => compare,
                        }
                    },
                    column_indices: vec![
                        ColumnIndex {
                            side: JoinSide::Right,
                            index: 1,
                        },
                        ColumnIndex {
                            side: JoinSide::Left,
                            index: 1,
                        },
                    ],
                    schema: Arc::new(Schema::new(vec![
                        right_batch.schema().field(1).clone(),
                        left_batch.schema().field(1).clone(),
                    ])),
                };
                let join: Arc<dyn ExecutionPlan> = Arc::new(BroadcastJoinExec::try_new(
                    schema.clone(),
                    left,
                    right,
                    vec![(
                        Arc::new(Column::new("lk", 0)),
                        Arc::new(Column::new("rk", 0)),
                    )],
                    jt,
                    if build_left {
                        JoinSide::Left
                    } else {
                        JoinSide::Right
                    },
                    mode != 0,
                    None,
                    false,
                    Some(filter),
                )?);
                for projection in [
                    (0..schema.fields().len()).collect::<Vec<_>>(),
                    vec![schema.fields().len() - 1],
                    vec![],
                ] {
                    let output = collect(crate::joins::test::execute_projected(
                        &join,
                        0,
                        SessionContext::new().task_ctx(),
                        &projection,
                    )?)
                    .await?;
                    let mut actual = vec![];
                    for b in output {
                        assert_eq!(b.schema().as_ref(), &schema.project(&projection)?);
                        for i in 0..b.num_rows() {
                            actual.push(
                                b.columns()
                                    .iter()
                                    .map(|c| {
                                        ScalarValue::try_from_array(c, i)
                                            .expect("valid test scalar")
                                            .to_string()
                                    })
                                    .collect::<Vec<_>>(),
                            );
                        }
                    }
                    let mut expected = expected
                        .iter()
                        .map(|r| projection.iter().map(|&i| r[i].clone()).collect::<Vec<_>>())
                        .collect::<Vec<_>>();
                    actual.sort();
                    expected.sort();
                    assert_eq!(
                        actual, expected,
                        "type={jt:?} build_left={build_left} mode={mode} compound={compound} projection={projection:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn reuse_candidate_columns_takes_survivors_and_dedups() -> Result<()> {
    use arrow::array::ArrayRef;

    use crate::{
        common::lazy::{LazyColumn, column},
        joins::bhj::reuse_candidate_columns,
    };

    // candidate-level takes use distinct values so outputs prove they come
    // from the gathered arrays, not from the source columns
    let taken: ArrayRef = Arc::new(Int32Array::from(vec![110, 120, 130]));
    let source: ArrayRef = Arc::new(Int32Array::from(vec![10, 20, 30, 40]));
    let mut cols = vec![
        column(source.clone()),
        column(source.clone()),
        column(source.clone()),
    ];
    let positions = Int32Array::from(vec![Some(2), None, Some(0)]);
    reuse_candidate_columns(&mut cols, &[7, 7, 8], &[(7, taken.clone())], &positions)?;
    // duplicated projections share one output column
    assert!(Arc::ptr_eq(&cols[0], &cols[1]));
    assert_eq!(
        cols[0].materialize()?.as_ref(),
        &Int32Array::from(vec![Some(130), None, Some(110)])
    );
    // non-shared projections keep their source-based columns
    assert_eq!(
        cols[2].materialize()?.as_ref(),
        &Int32Array::from(vec![10, 20, 30, 40])
    );
    Ok(())
}

/// Build-side-output semi joins sharing the `skip_joined_build_rows`
/// optimization in `semi_join.rs`: TPCH q21's LeftSemi JoinBuildLeft
/// (`RProbedLeftSemiJoiner`) and its symmetric RightSemi JoinBuildRight
/// (`LProbedRightSemiJoiner`). Matched build rows are skipped by later probe
/// candidates. Expected outputs come from a reference nested-loop
/// implementation and are compared row by row, not just by row count.
mod semi_build_side_output {
    use std::{
        fmt::{Display, Formatter},
        hash::{Hash, Hasher},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use arrow::{
        array::{ArrayRef, Int32Array, RecordBatch},
        datatypes::{DataType, Field, Schema},
    };
    use auron_memmgr::MemManager;
    use datafusion::{
        common::{JoinSide, Result, ScalarValue},
        logical_expr::{ColumnarValue, Operator},
        physical_expr::{
            PhysicalExprRef,
            expressions::{BinaryExpr, Column, Literal, NotExpr},
        },
        physical_plan::{
            ExecutionPlan, PhysicalExpr, common::collect, joins::utils::build_join_schema,
            test::TestMemoryExec,
        },
        prelude::SessionContext,
    };

    use crate::{
        broadcast_join_build_hash_map_exec::BroadcastJoinBuildHashMapExec,
        broadcast_join_exec::BroadcastJoinExec,
        joins::{ColumnIndex, JoinFilter as CompactFilter, join_utils::JoinType},
    };

    type KVRow = (Option<i32>, Option<i32>);

    /// The two build-side-output semi join configurations.
    #[derive(Clone, Copy, Debug)]
    enum SemiCase {
        /// LeftSemi with the build side on the left: outputs left (= build) rows
        LeftSemiBuildLeft,
        /// RightSemi with the build side on the right: outputs right (= build) rows
        RightSemiBuildRight,
    }

    const SEMI_CASES: [SemiCase; 2] = [SemiCase::LeftSemiBuildLeft, SemiCase::RightSemiBuildRight];

    /// Residual filter semantics of the reference implementation: a null
    /// operand makes the comparison null, which does not match.
    fn filter_matches(op: Operator, l: Option<i32>, r: Option<i32>) -> bool {
        match (l, r) {
            (Some(l), Some(r)) => match op {
                Operator::Eq => l == r,
                Operator::NotEq => l != r,
                Operator::Lt => l < r,
                Operator::LtEq => l <= r,
                Operator::Gt => l > r,
                Operator::GtEq => l >= r,
                _ => unimplemented!("unsupported test filter op: {op:?}"),
            },
            _ => false,
        }
    }

    /// How the residual filter is spelled in the plan. The direct, `NOT` and
    /// column-vs-expression forms are recognized comparisons (fast path); the
    /// compound and double-negation forms must keep the generic
    /// gather-and-evaluate path with identical semantics.
    #[derive(Clone, Copy, Debug)]
    enum FilterExpr {
        /// `lv <op> rv`
        Compare(Operator),
        /// `NOT (lv <op> rv)`, accepting the same pairs as the negated op
        NotCompare(Operator),
        /// `lv <op> (rv + offset)`: a bare column against an expression
        CompareOffset(Operator, i32),
        /// `(lv <op> rv) AND (lv <op> rv)`, a compound root with the
        /// comparison's own semantics
        AndCompare(Operator),
        /// `NOT (NOT (lv <op> rv))`, a nested negation that is not recognized
        DoubleNot(Operator),
    }

    impl FilterExpr {
        fn op(self) -> Operator {
            match self {
                Self::Compare(op)
                | Self::NotCompare(op)
                | Self::CompareOffset(op, _)
                | Self::AndCompare(op)
                | Self::DoubleNot(op) => op,
            }
        }

        /// Reference semantics: null operands reject the pair. Every spelling
        /// reduces to one comparison here: `NOT` and the duplicated conjunct
        /// accept exactly the pairs of the negated / plain comparison, and the
        /// offset shifts the right operand before comparing.
        fn reference_match(self, l: Option<i32>, r: Option<i32>) -> bool {
            match self {
                Self::Compare(op) | Self::AndCompare(op) | Self::DoubleNot(op) => {
                    filter_matches(op, l, r)
                }
                Self::NotCompare(Operator::Eq) => filter_matches(Operator::NotEq, l, r),
                Self::NotCompare(Operator::NotEq) => filter_matches(Operator::Eq, l, r),
                Self::NotCompare(Operator::Lt) => filter_matches(Operator::GtEq, l, r),
                Self::NotCompare(op) => unimplemented!("unsupported test filter op: {op:?}"),
                Self::CompareOffset(op, offset) => filter_matches(op, l, r.map(|r| r + offset)),
            }
        }

        fn build(self) -> PhysicalExprRef {
            let compare = |rhs: PhysicalExprRef| -> PhysicalExprRef {
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("lv", 1)),
                    self.op(),
                    rhs,
                ))
            };
            match self {
                Self::Compare(_) => compare(Arc::new(Column::new("rv", 0))),
                Self::NotCompare(_) => {
                    Arc::new(NotExpr::new(compare(Arc::new(Column::new("rv", 0)))))
                }
                Self::CompareOffset(_, offset) => compare(Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("rv", 0)),
                    Operator::Plus,
                    Arc::new(Literal::new(ScalarValue::Int32(Some(offset)))),
                ))),
                Self::AndCompare(_) => {
                    let compare = compare(Arc::new(Column::new("rv", 0)));
                    Arc::new(BinaryExpr::new(compare.clone(), Operator::And, compare))
                }
                Self::DoubleNot(_) => Arc::new(NotExpr::new(Arc::new(NotExpr::new(compare(
                    Arc::new(Column::new("rv", 0)),
                ))))),
            }
        }
    }

    fn kv_batch(prefix: &str, rows: &[KVRow]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(format!("{prefix}k"), DataType::Int32, true),
            Field::new(format!("{prefix}v"), DataType::Int32, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.0))) as ArrayRef,
                Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.1))),
            ],
        )
        .expect("valid test batch")
    }

    /// Expected semi join output rows: build rows having a key-equal probe
    /// row that satisfies `lv <op> rv`, each build row output at most once
    /// (duplicate build rows stay separate output rows).
    fn reference(
        case: SemiCase,
        build_rows: &[KVRow],
        probe_rows: &[KVRow],
        form: FilterExpr,
    ) -> Vec<Vec<String>> {
        let scalar = |v: Option<i32>| ScalarValue::Int32(v).to_string();
        let mut expected: Vec<Vec<String>> = build_rows
            .iter()
            .filter(|b| {
                b.0.is_some()
                    && probe_rows.iter().any(|p| {
                        b.0 == p.0 && {
                            // residual filter is `lv <op> rv` regardless
                            // of which side is built
                            let (l_v, r_v) = match case {
                                SemiCase::LeftSemiBuildLeft => (b.1, p.1),
                                SemiCase::RightSemiBuildRight => (p.1, b.1),
                            };
                            form.reference_match(l_v, r_v)
                        }
                    })
            })
            .map(|b| vec![scalar(b.0), scalar(b.1)])
            .collect();
        expected.sort();
        expected
    }

    /// Wraps the residual filter expression and counts the candidate rows it
    /// is evaluated on, letting tests assert that already matched build rows
    /// stop entering later candidate buffers.
    #[derive(Debug)]
    struct CountingFilterExpr {
        inner: PhysicalExprRef,
        evaluated_rows: Arc<AtomicUsize>,
    }

    impl CountingFilterExpr {
        fn new(inner: PhysicalExprRef, evaluated_rows: Arc<AtomicUsize>) -> Self {
            Self {
                inner,
                evaluated_rows,
            }
        }
    }

    impl PartialEq for CountingFilterExpr {
        fn eq(&self, other: &Self) -> bool {
            self.inner.eq(&other.inner)
        }
    }

    impl Eq for CountingFilterExpr {}

    impl Hash for CountingFilterExpr {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.inner.hash(state);
        }
    }

    impl Display for CountingFilterExpr {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingFilterExpr({})", self.inner)
        }
    }

    impl PhysicalExpr for CountingFilterExpr {
        fn data_type(&self, input_schema: &Schema) -> Result<DataType> {
            self.inner.data_type(input_schema)
        }

        fn nullable(&self, input_schema: &Schema) -> Result<bool> {
            self.inner.nullable(input_schema)
        }

        fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
            self.evaluated_rows
                .fetch_add(batch.num_rows(), Ordering::Relaxed);
            self.inner.evaluate(batch)
        }

        fn children(&self) -> Vec<&PhysicalExprRef> {
            vec![&self.inner]
        }

        fn with_new_children(
            self: Arc<Self>,
            children: Vec<PhysicalExprRef>,
        ) -> Result<PhysicalExprRef> {
            Ok(Arc::new(Self::new(
                children[0].clone(),
                self.evaluated_rows.clone(),
            )))
        }

        fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            write!(f, "fmt_sql not used")
        }
    }

    /// Runs the semi join of `case` with the given residual filter spelling,
    /// probing with one batch per entry of `probe_batches`, and returns the
    /// sorted output rows.
    async fn collect_output(
        case: SemiCase,
        build_rows: &[KVRow],
        probe_batches: &[Vec<KVRow>],
        filter_form: FilterExpr,
        evaluated_rows: Option<Arc<AtomicUsize>>,
    ) -> Result<Vec<Vec<String>>> {
        MemManager::init(1000000);
        let (build_prefix, build_key) = match case {
            SemiCase::LeftSemiBuildLeft => ("l", "lk"),
            SemiCase::RightSemiBuildRight => ("r", "rk"),
        };
        let probe_prefix = match case {
            SemiCase::LeftSemiBuildLeft => "r",
            SemiCase::RightSemiBuildRight => "l",
        };
        let build_batch = kv_batch(build_prefix, build_rows);
        let probe_batches: Vec<RecordBatch> = probe_batches
            .iter()
            .map(|rows| kv_batch(probe_prefix, rows))
            .collect();
        let probe_or_empty = kv_batch(probe_prefix, &[]);
        let probe_schema = probe_batches.first().unwrap_or(&probe_or_empty).schema();
        let (left_batch, right_batch) = match case {
            SemiCase::LeftSemiBuildLeft => (build_batch.clone(), probe_or_empty),
            SemiCase::RightSemiBuildRight => (probe_or_empty, build_batch.clone()),
        };

        let memory = |batch: RecordBatch| -> Result<Arc<dyn ExecutionPlan>> {
            Ok(Arc::new(TestMemoryExec::try_new(
                &[vec![batch.clone()]],
                batch.schema(),
                None,
            )?))
        };
        let built: Arc<dyn ExecutionPlan> = Arc::new(BroadcastJoinBuildHashMapExec::new(
            memory(build_batch)?,
            vec![Arc::new(Column::new(build_key, 0)) as PhysicalExprRef],
        ));
        let probed: Arc<dyn ExecutionPlan> = Arc::new(TestMemoryExec::try_new(
            &[probe_batches],
            probe_schema,
            None,
        )?);
        let (left, right, join_type, build_side) = match case {
            SemiCase::LeftSemiBuildLeft => (built, probed, JoinType::LeftSemi, JoinSide::Left),
            SemiCase::RightSemiBuildRight => (probed, built, JoinType::RightSemi, JoinSide::Right),
        };

        let filter_expr: PhysicalExprRef = match evaluated_rows {
            Some(counter) => {
                Arc::new(CountingFilterExpr::new(filter_form.build(), counter)) as PhysicalExprRef
            }
            None => filter_form.build(),
        };
        let filter = CompactFilter {
            expression: filter_expr,
            column_indices: vec![
                ColumnIndex {
                    side: JoinSide::Right,
                    index: 1,
                },
                ColumnIndex {
                    side: JoinSide::Left,
                    index: 1,
                },
            ],
            schema: Arc::new(Schema::new(vec![
                right_batch.schema().field(1).clone(),
                left_batch.schema().field(1).clone(),
            ])),
        };

        let schema = Arc::new(
            build_join_schema(
                &left_batch.schema(),
                &right_batch.schema(),
                &join_type.try_into()?,
            )
            .0,
        );
        let join = BroadcastJoinExec::try_new(
            schema,
            left,
            right,
            vec![(
                Arc::new(Column::new("lk", 0)),
                Arc::new(Column::new("rk", 0)),
            )],
            join_type,
            build_side,
            true,
            None,
            false,
            Some(filter),
        )?;
        let output = collect(join.execute(0, SessionContext::new().task_ctx())?).await?;
        let mut actual = vec![];
        for batch in output {
            for row in 0..batch.num_rows() {
                actual.push(
                    batch
                        .columns()
                        .iter()
                        .map(|c| {
                            ScalarValue::try_from_array(c, row)
                                .expect("valid test scalar")
                                .to_string()
                        })
                        .collect::<Vec<_>>(),
                );
            }
        }
        actual.sort();
        Ok(actual)
    }

    /// Same key revisited by several probe batches, same-key build rows with
    /// different filter outcomes, a first false/null candidate followed by a
    /// true one, duplicate build rows and null keys/filter columns.
    #[tokio::test]
    async fn multi_probe_batches() -> Result<()> {
        let build_rows: Vec<KVRow> = vec![
            (Some(1), Some(5)),
            (Some(1), Some(15)),
            (Some(1), Some(25)),
            (Some(2), Some(40)),
            (Some(3), Some(50)),
            (Some(1), Some(5)), // duplicate of row 0: output multiplicity kept
            (Some(6), None),    // null filter operand: never matches
            (Some(7), Some(80)),
            (None, Some(90)), // null key: never matches
        ];
        let probe_batches: Vec<Vec<KVRow>> = vec![
            vec![
                (Some(1), Some(10)),
                (Some(3), Some(45)),
                (Some(5), Some(99)),
            ],
            vec![(Some(1), Some(10)), (Some(7), None)],
            vec![
                (Some(1), Some(20)),
                (Some(2), Some(40)),
                (Some(6), Some(60)),
                (Some(7), Some(85)),
                (None, Some(90)),
            ],
        ];
        let probe_rows: Vec<KVRow> = probe_batches.iter().flatten().copied().collect();
        for case in SEMI_CASES {
            for op in [Operator::NotEq, Operator::Lt] {
                // every spelling of `lv <op> rv` must accept the same pairs,
                // on both the recognized and the generic evaluation paths
                for form in [
                    FilterExpr::Compare(op),
                    FilterExpr::NotCompare(op),
                    FilterExpr::CompareOffset(op, 1),
                    FilterExpr::AndCompare(op),
                    FilterExpr::DoubleNot(op),
                ] {
                    let expected = reference(case, &build_rows, &probe_rows, form);
                    let actual =
                        collect_output(case, &build_rows, &probe_batches, form, None).await?;
                    assert_eq!(actual, expected, "case={case:?} form={form:?}");
                }
            }
        }
        Ok(())
    }

    /// No match, all match, empty build, empty probe and an empty batch in
    /// between probe batches.
    #[tokio::test]
    async fn edge_cases() -> Result<()> {
        for (build_rows, probe_batches) in [
            // key matches with every filter outcome false
            (
                vec![(Some(1), Some(5)), (Some(2), None)] as Vec<KVRow>,
                vec![vec![
                    (Some(1), Some(5)),
                    (Some(2), Some(3)),
                    (Some(3), Some(7)),
                ]],
            ),
            // every build row matches
            (
                vec![(Some(1), Some(10)), (Some(2), Some(20))],
                vec![vec![(Some(1), Some(100)), (Some(2), Some(200))]],
            ),
            // empty build side
            (vec![], vec![vec![(Some(1), Some(1))]]),
            // empty probe side
            (vec![(Some(1), Some(1))], vec![]),
            // empty batch in between probe batches
            (
                vec![(Some(1), Some(1))],
                vec![vec![], vec![(Some(1), Some(2))]],
            ),
        ] {
            let probe_rows: Vec<KVRow> = probe_batches.iter().flatten().copied().collect();
            for case in SEMI_CASES {
                for op in [Operator::NotEq, Operator::Lt] {
                    let expected =
                        reference(case, &build_rows, &probe_rows, FilterExpr::Compare(op));
                    let actual = collect_output(
                        case,
                        &build_rows,
                        &probe_batches,
                        FilterExpr::Compare(op),
                        None,
                    )
                    .await?;
                    assert_eq!(
                        actual, expected,
                        "case={case:?} op={op:?} build={build_rows:?} probe={probe_batches:?}"
                    );
                }
            }
        }
        Ok(())
    }

    /// More key-equal candidate pairs than the filter chunk size, so the
    /// candidate buffer flushes in the middle of a probe row and later probe
    /// batches revisit already matched build rows.
    #[tokio::test]
    async fn across_candidate_chunk_boundary() -> Result<()> {
        use datafusion_ext_commons::batch_size;

        let op = Operator::NotEq;
        let n = batch_size() + 3;
        let build_rows: Vec<KVRow> = (0..n).map(|i| (Some(1), Some(i as i32))).collect();
        let probe_batches: Vec<Vec<KVRow>> = vec![
            // three same-key probe rows in one batch: the first overflows the
            // chunk buffer mid-row, the next two revisit its tail candidates
            vec![(Some(1), Some(n as i32)); 3],
            vec![(Some(1), Some(n as i32 + 1))],
        ];
        let probe_rows: Vec<KVRow> = probe_batches.iter().flatten().copied().collect();
        for case in SEMI_CASES {
            let expected = reference(case, &build_rows, &probe_rows, FilterExpr::Compare(op));
            let actual = collect_output(
                case,
                &build_rows,
                &probe_batches,
                FilterExpr::Compare(op),
                None,
            )
            .await?;
            assert_eq!(actual, expected, "case={case:?}");
        }
        Ok(())
    }

    /// Once a build row has matched, later probe candidates for it are
    /// skipped before key comparison and filter evaluation.
    #[tokio::test]
    async fn skips_matched_build_rows() -> Result<()> {
        let op = Operator::NotEq;
        let build_rows: Vec<KVRow> = vec![
            (Some(1), Some(10)),
            (Some(1), Some(20)),
            (Some(2), Some(30)),
        ];
        let probe_batches: Vec<Vec<KVRow>> = vec![
            vec![(Some(1), Some(10))], // matches (1,20) only
            vec![(Some(1), Some(20))], // matches (1,10) only
            vec![(Some(1), Some(30))], // both already matched: evaluated on nothing
        ];
        let probe_rows: Vec<KVRow> = probe_batches.iter().flatten().copied().collect();
        for case in SEMI_CASES {
            let evaluated = Arc::new(AtomicUsize::new(0));
            let expected = reference(case, &build_rows, &probe_rows, FilterExpr::Compare(op));
            let actual = collect_output(
                case,
                &build_rows,
                &probe_batches,
                FilterExpr::Compare(op),
                Some(evaluated.clone()),
            )
            .await?;
            assert_eq!(actual, expected, "case={case:?}");
            // batch 1 evaluates its 2 candidates, batch 2 only the still
            // unmatched one, batch 3 nothing; a joiner re-evaluating matched
            // rows would evaluate 2 + 2 + 2 = 6 candidate pairs
            assert_eq!(evaluated.load(Ordering::Relaxed), 3, "case={case:?}");
        }
        Ok(())
    }
}

#[tokio::test]
async fn primitive_and_general_join_paths_match_without_residual() -> Result<()> {
    use arrow::array::{ArrayRef, Int64Array};
    use datafusion::{
        common::{JoinSide, ScalarValue},
        physical_plan::{
            ExecutionPlan, common::collect, joins::utils::build_join_schema, test::TestMemoryExec,
        },
    };

    use crate::{
        broadcast_join_exec::BroadcastJoinExec,
        joins::join_hash_map::{
            create_join_hash_map_from_data_batch, create_join_hash_map_with_hashes,
            join_create_hashes, join_hash_map_schema,
        },
    };

    let batch = |prefix: &str, rows: &[(Option<i64>, i64)]| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new(format!("{prefix}k"), DataType::Int64, true),
                Field::new(format!("{prefix}v"), DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.0))) as ArrayRef,
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            ],
        )
    };
    auron_memmgr::MemManager::init(1000000);
    let left = batch(
        "l",
        &[(None, 0), (Some(1), 10), (Some(1), 11), (Some(2), 20)],
    )?;
    let right = batch(
        "r",
        &[(Some(1), 12), (Some(1), 13), (None, 1), (Some(3), 30)],
    )?;
    let memory = |batches: Vec<RecordBatch>, schema| -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(TestMemoryExec::try_new(&[batches], schema, None)?))
    };
    let rows = |batches: Vec<RecordBatch>| -> Result<Vec<Vec<String>>> {
        let mut rows = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                rows.push(
                    batch
                        .columns()
                        .iter()
                        .map(|col| ScalarValue::try_from_array(col, row).map(|v| v.to_string()))
                        .collect::<Result<Vec<_>>>()?,
                );
            }
        }
        rows.sort();
        Ok(rows)
    };
    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
        JoinType::RightAnti,
        JoinType::Existence,
    ] {
        let schema = if jt == JoinType::Existence {
            Arc::new(Schema::new(
                [
                    left.schema().fields().to_vec(),
                    vec![Arc::new(Field::new("exists", DataType::Boolean, false))],
                ]
                .concat(),
            ))
        } else {
            Arc::new(build_join_schema(&left.schema(), &right.schema(), &jt.try_into()?).0)
        };
        for build_left in [false, true] {
            let mut outputs = Vec::new();
            for primitive in [false, true] {
                let (build, probe, key_name) = if build_left {
                    (&left, &right, "lk")
                } else {
                    (&right, &left, "rk")
                };
                let keys = vec![build.column(0).clone()];
                let key = Arc::new(Column::new(key_name, 0)) as PhysicalExprRef;
                let map = if primitive {
                    create_join_hash_map_from_data_batch(build.clone(), &[key])?
                } else {
                    create_join_hash_map_with_hashes(
                        build.clone(),
                        keys.clone(),
                        join_create_hashes(build.num_rows(), &keys),
                    )?
                };
                assert_eq!(map.exact_key_matches(), primitive);
                let built = memory(
                    map.to_hash_map_batches(None)?,
                    join_hash_map_schema(&build.schema()),
                )?;
                let probed = memory(vec![probe.slice(0, 2), probe.slice(2, 2)], probe.schema())?;
                let (left_plan, right_plan) = if build_left {
                    (built, probed)
                } else {
                    (probed, built)
                };
                let join = BroadcastJoinExec::try_new(
                    schema.clone(),
                    left_plan,
                    right_plan,
                    vec![(
                        Arc::new(Column::new("lk", 0)),
                        Arc::new(Column::new("rk", 0)),
                    )],
                    jt,
                    if build_left {
                        JoinSide::Left
                    } else {
                        JoinSide::Right
                    },
                    true,
                    None,
                    false,
                    None,
                )?;
                outputs.push(rows(
                    collect(join.execute(0, SessionContext::new().task_ctx())?).await?,
                )?);
            }
            assert_eq!(
                outputs[0], outputs[1],
                "join={jt:?} build_left={build_left}"
            );
        }
    }
    Ok(())
}

#[test]
fn reuse_candidate_columns_identity_positions_share_payload() -> Result<()> {
    use arrow::array::ArrayRef;

    use crate::{
        common::lazy::{LazyColumn, column},
        joins::bhj::reuse_candidate_columns,
    };

    let taken: ArrayRef = Arc::new(Int32Array::from(vec![10, 20]));
    let mut cols = vec![column(taken.clone())];
    reuse_candidate_columns(
        &mut cols,
        &[0],
        &[(0, taken.clone())],
        &Int32Array::from(vec![0, 1]),
    )?;
    // identity survivor positions reuse the gathered array without copying
    assert!(Arc::ptr_eq(&cols[0].materialize()?, &taken));
    Ok(())
}
