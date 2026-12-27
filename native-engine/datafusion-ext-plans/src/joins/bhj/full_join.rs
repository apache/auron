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
    ops::Range,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use arrow::{
    array::{Array, ArrayRef, Int32Array, UInt32Array, new_null_array},
    buffer::NullBuffer,
};
use async_trait::async_trait;
use bitvec::{bitvec, prelude::BitVec};
use datafusion::{common::Result, physical_plan::metrics::Time};
use datafusion_ext_commons::{arrow::eq_comparator::EqComparator, likely};

use crate::{
    broadcast_join_exec::Joiner,
    common::{
        execution_context::WrappedLazyBatchSender,
        lazy::{
            CACHE, ColumnBatch, LazyBatch, LazyBatchRef, LazyColumnRef, column, evaluate_columns,
            take_lazy_columns,
        },
        timer_helper::TimerHelper,
    },
    joins::{
        JoinParams,
        bhj::{
            ProbeSide, filter_cols, filter_rows_indexed,
            full_join::ProbeSide::{L, R},
            reuse_candidate_columns,
        },
        join_hash_map::{JoinHashMap, MapValue, i32_row_indices},
    },
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JoinerParams {
    probe_side: ProbeSide,
    probe_side_outer: bool,
    build_side_outer: bool,
}

impl JoinerParams {
    pub const fn new(
        probe_side: ProbeSide,
        probe_side_outer: bool,
        build_side_outer: bool,
    ) -> Self {
        Self {
            probe_side,
            probe_side_outer,
            build_side_outer,
        }
    }
}

pub const LEFT_PROBED_INNER: i32 = 0;
pub const LEFT_PROBED_LEFT: i32 = 1;
pub const LEFT_PROBED_RIGHT: i32 = 2;
pub const LEFT_PROBED_OUTER: i32 = 3;

pub const RIGHT_PROBED_INNER: i32 = 4;
pub const RIGHT_PROBED_LEFT: i32 = 5;
pub const RIGHT_PROBED_RIGHT: i32 = 6;
pub const RIGHT_PROBED_OUTER: i32 = 7;

pub type LProbedInnerJoiner = FullJoiner<LEFT_PROBED_INNER>;
pub type LProbedLeftJoiner = FullJoiner<LEFT_PROBED_LEFT>;
pub type LProbedRightJoiner = FullJoiner<LEFT_PROBED_RIGHT>;
pub type LProbedFullOuterJoiner = FullJoiner<LEFT_PROBED_OUTER>;
pub type RProbedInnerJoiner = FullJoiner<RIGHT_PROBED_INNER>;
pub type RProbedLeftJoiner = FullJoiner<RIGHT_PROBED_LEFT>;
pub type RProbedRightJoiner = FullJoiner<RIGHT_PROBED_RIGHT>;
pub type RProbedFullOuterJoiner = FullJoiner<RIGHT_PROBED_OUTER>;

const fn get_joiner(p: i32) -> JoinerParams {
    match p {
        LEFT_PROBED_INNER => JoinerParams::new(L, false, false),
        LEFT_PROBED_LEFT => JoinerParams::new(L, true, false),
        LEFT_PROBED_RIGHT => JoinerParams::new(L, false, true),
        LEFT_PROBED_OUTER => JoinerParams::new(L, true, true),
        RIGHT_PROBED_INNER => JoinerParams::new(R, false, false),
        RIGHT_PROBED_LEFT => JoinerParams::new(R, false, true),
        RIGHT_PROBED_RIGHT => JoinerParams::new(R, true, false),
        RIGHT_PROBED_OUTER => JoinerParams::new(R, true, true),
        _ => unreachable!(),
    }
}

pub struct FullJoiner<const P: i32> {
    join_params: JoinParams,
    output_sender: Arc<WrappedLazyBatchSender>,
    map: Arc<dyn JoinHashMap>,
    map_joined: BitVec,
    output_rows: AtomicUsize,
}

impl<const P: i32> FullJoiner<P> {
    pub fn new(
        join_params: JoinParams,
        map: Arc<dyn JoinHashMap>,
        output_sender: Arc<WrappedLazyBatchSender>,
    ) -> Self {
        let map_joined = bitvec![0; map.num_rows()];
        Self {
            join_params,
            output_sender,
            map,
            map_joined,
            output_rows: AtomicUsize::new(0),
        }
    }

    fn create_probed_key_columns(&self, probed_batch: &dyn LazyBatch) -> Result<Vec<ArrayRef>> {
        let probed_key_exprs = match get_joiner(P).probe_side {
            L => &self.join_params.left_keys,
            R => &self.join_params.right_keys,
        };
        evaluate_columns(probed_batch, probed_key_exprs)
    }

    async fn process_candidates<const EXACT: bool>(
        mut self: Pin<&mut Self>,
        probed_batch: &dyn LazyBatch,
        mapped_indices: &[u32],
        map_values: &[MapValue],
        probed_valids: Option<&NullBuffer>,
        eq: Option<&EqComparator>,
        probed_side_compare_time: &Time,
        build_output_time: &Time,
    ) -> Result<()> {
        let mut probe_indices: Vec<u32> = vec![];
        let mut build_indices: Vec<u32> = vec![];
        let mut chunk_start = 0;

        let batch_size = self.join_params.batch_size.max(1);
        let mut probed_joined =
            bitvec![0; if get_joiner(P).probe_side_outer { probed_batch.num_rows() } else { 0 }];
        let _probed_side_compare_timer = probed_side_compare_time.timer();

        for row_idx in 0..probed_batch.num_rows() {
            if probed_valids
                .as_ref()
                .map(|nb| nb.is_valid(row_idx))
                .unwrap_or(true)
            {
                let map_value = map_values[row_idx];

                let single = [map_value.get_single()];
                let candidates = if map_value.is_single() {
                    single.as_slice()
                } else if map_value.is_range() {
                    map_value.get_range(mapped_indices)
                } else {
                    &[]
                };
                for &map_idx in candidates {
                    if EXACT
                        || likely!(
                            eq.expect("general join comparator")
                                .eq(row_idx, map_idx as usize)
                        )
                    {
                        probe_indices.push(row_idx as u32);
                        build_indices.push(map_idx);
                    }
                    if probe_indices.len() >= batch_size {
                        probed_side_compare_time
                            .exclude_timer_async(self.as_mut().flush_hash_joined(
                                probed_batch,
                                chunk_start..row_idx,
                                &mut probed_joined,
                                std::mem::take(&mut probe_indices),
                                std::mem::take(&mut build_indices),
                                build_output_time,
                            ))
                            .await?;
                        chunk_start = row_idx;
                    }
                }
            }

            // Bound deferred unmatched probe rows as well as candidate pairs.
            if get_joiner(P).probe_side_outer && row_idx + 1 - chunk_start >= batch_size {
                probed_side_compare_time
                    .exclude_timer_async(self.as_mut().flush_hash_joined(
                        probed_batch,
                        chunk_start..row_idx + 1,
                        &mut probed_joined,
                        std::mem::take(&mut probe_indices),
                        std::mem::take(&mut build_indices),
                        build_output_time,
                    ))
                    .await?;
                chunk_start = row_idx + 1;
            }
        }

        // Outer rows with no candidates still need a null-extended output row.
        let num_rows = probed_batch.num_rows();
        if !probe_indices.is_empty() || (get_joiner(P).probe_side_outer && chunk_start < num_rows) {
            probed_side_compare_time
                .exclude_timer_async(self.as_mut().flush_hash_joined(
                    probed_batch,
                    chunk_start..num_rows,
                    &mut probed_joined,
                    probe_indices,
                    build_indices,
                    build_output_time,
                ))
                .await?;
        }
        Ok(())
    }

    async fn flush(
        &self,
        probe_cols: Vec<LazyColumnRef>,
        build_cols: Vec<LazyColumnRef>,
        num_rows: usize,
    ) -> Result<()> {
        let output_batch = ColumnBatch::try_new(
            self.join_params.projection.schema.clone(),
            match get_joiner(P).probe_side {
                L => [probe_cols, build_cols].concat(),
                R => [build_cols, probe_cols].concat(),
            },
            num_rows,
        )?;
        self.output_rows.fetch_add(output_batch.num_rows(), Relaxed);
        self.output_sender.send(output_batch).await;
        Ok(())
    }

    /// Only `probe_rows` are complete; the final candidate row may continue in
    /// another chunk. Keep match bits across chunks and emit outer nulls
    /// only for completed rows.
    async fn flush_hash_joined(
        mut self: Pin<&mut Self>,
        probed_batch: &dyn LazyBatch,
        probe_rows: Range<usize>,
        probed_joined: &mut BitVec,
        probe_indices: Vec<u32>,
        build_indices: Vec<u32>,
        build_output_time: &Time,
    ) -> Result<()> {
        let _build_output_timer = build_output_time.timer();
        let (pcols, bcols, num_rows) = self.as_mut().build_hash_joined_output(
            probed_batch,
            probe_rows,
            probed_joined,
            probe_indices,
            build_indices,
        )?;
        build_output_time
            .exclude_timer_async(self.flush(pcols, bcols, num_rows))
            .await?;
        Ok(())
    }

    /// Gather the output columns for the matched candidates. The residual
    /// filter's candidate-level takes and the output takes share one lazy
    /// cache scope, and output columns reading the filter's source columns
    /// reuse those takes instead of gathering the source again.
    fn build_hash_joined_output(
        mut self: Pin<&mut Self>,
        probed_batch: &dyn LazyBatch,
        probe_rows: Range<usize>,
        probed_joined: &mut BitVec,
        probe_indices: Vec<u32>,
        build_indices: Vec<u32>,
    ) -> Result<(Vec<LazyColumnRef>, Vec<LazyColumnRef>, usize)> {
        CACHE.with_scope(|| {
            // Filter before null extension: equality matches can all fail the
            // condition.
            let mut candidate_takes = None;
            let (probe_indices, build_indices) = match &self.join_params.residual_filter {
                Some(filter) if !probe_indices.is_empty() => {
                    let survived = match filter_rows_indexed(
                        filter,
                        get_joiner(P).probe_side,
                        probed_batch,
                        self.map.as_ref(),
                        &probe_indices,
                        &build_indices,
                    )? {
                        Some(survived) => {
                            // no candidate-level takes to reuse: the output
                            // takes below gather just the survivors from the
                            // source columns
                            survived
                        }
                        None => {
                            let (cols, taken) = filter_cols(
                                filter,
                                get_joiner(P).probe_side,
                                probed_batch,
                                self.map.as_ref(),
                                &probe_indices,
                                &build_indices,
                            )?;
                            let survived = filter.apply_rows(cols, probe_indices.len())?;
                            if !get_joiner(P).probe_side_outer {
                                let positions =
                                    survived.iter().map(|&i| i as i32).collect::<Int32Array>();
                                candidate_takes = Some((taken, positions));
                            }
                            survived
                        }
                    };
                    (
                        survived
                            .iter()
                            .map(|&i| probe_indices[i as usize])
                            .collect::<Vec<_>>(),
                        survived
                            .iter()
                            .map(|&i| build_indices[i as usize])
                            .collect::<Vec<_>>(),
                    )
                }
                _ => (probe_indices, build_indices),
            };

            let (probe_indices, build_indices): (Vec<u32>, UInt32Array) =
                if get_joiner(P).probe_side_outer {
                    for &row_idx in &probe_indices {
                        probed_joined.set(row_idx as usize, true);
                    }
                    let mut probes = Vec::with_capacity(probe_indices.len() + probe_rows.len());
                    let mut builds: Vec<Option<u32>> = Vec::with_capacity(probes.capacity());
                    let mut i = 0;
                    for row_idx in probe_rows.map(|row_idx| row_idx as u32) {
                        while probe_indices.get(i) == Some(&row_idx) {
                            probes.push(row_idx);
                            builds.push(Some(build_indices[i]));
                            i += 1;
                        }
                        if !probed_joined[row_idx as usize] {
                            probes.push(row_idx);
                            builds.push(None);
                        }
                    }
                    // A large duplicate-key range can end this chunk mid-row.
                    probes.extend_from_slice(&probe_indices[i..]);
                    builds.extend(build_indices[i..].iter().copied().map(Some));
                    (probes, builds.into())
                } else {
                    (probe_indices, build_indices.into())
                };
            let num_rows = probe_indices.len();

            assert_eq!(probe_indices.len(), build_indices.len());

            let pprojection = match get_joiner(P).probe_side {
                L => &self.join_params.projection.left,
                R => &self.join_params.projection.right,
            };
            let pprojected = pprojection
                .iter()
                .map(|&i| probed_batch.get_column(i))
                .collect::<Result<Vec<_>>>()?;
            let bcol_indices = match get_joiner(P).probe_side {
                L => self.join_params.projection.right.clone(),
                R => self.join_params.projection.left.clone(),
            };

            // fast path for the case where every probed records have 1-to-1 joined
            let pcols = if probe_indices.len() == probed_batch.num_rows()
                && probe_indices
                    .iter()
                    .zip(0..probed_batch.num_rows() as u32)
                    .all(|(&idx, i)| idx == i)
            {
                pprojected
            } else {
                let indices = i32_row_indices(&UInt32Array::from(probe_indices));
                let mut pcols = take_lazy_columns(&pprojected, &indices)?;
                if let Some((taken, positions)) = &candidate_takes {
                    reuse_candidate_columns(&mut pcols, pprojection, &taken.probe, positions)?;
                }
                pcols
            };

            if get_joiner(P).build_side_outer {
                for idx in build_indices.iter().flatten() {
                    self.map_joined.set(idx as usize, true);
                }
            }
            let mut bcols = self.map.gather_lazy_columns(&bcol_indices, build_indices)?;
            if let Some((taken, positions)) = &candidate_takes {
                reuse_candidate_columns(&mut bcols, &bcol_indices, &taken.build, positions)?;
            }
            Ok((pcols, bcols, num_rows))
        })
    }
}

#[async_trait]
impl<const P: i32> Joiner for FullJoiner<P> {
    async fn join(
        mut self: Pin<&mut Self>,
        probed_batch: LazyBatchRef,
        probed_side_hash_time: &Time,
        probed_side_search_time: &Time,
        probed_side_compare_time: &Time,
        build_output_time: &Time,
    ) -> Result<()> {
        // Probe key evaluation can fail even when no build key can match.
        let probed_key_columns = self.create_probed_key_columns(probed_batch.as_ref())?;
        if self.map.is_all_nulls() {
            if get_joiner(P).probe_side_outer {
                let num_rows = probed_batch.num_rows();
                let batch_size = self.join_params.batch_size.max(1);
                let mut probed_joined = bitvec![0; num_rows];
                for start in (0..num_rows).step_by(batch_size) {
                    let end = (start + batch_size).min(num_rows);
                    self.as_mut()
                        .flush_hash_joined(
                            probed_batch.as_ref(),
                            start..end,
                            &mut probed_joined,
                            vec![],
                            vec![],
                            build_output_time,
                        )
                        .await?;
                }
            }
            return Ok(());
        }
        let map = self.map.clone();
        let exact = map.exact_key_matches();
        let eq = if exact {
            None
        } else {
            Some(EqComparator::try_new(
                &probed_key_columns,
                map.key_columns(),
            )?)
        };

        let probed_valids = probed_key_columns
            .iter()
            .map(|col| col.logical_nulls())
            .reduce(|nb1, nb2| NullBuffer::union(nb1.as_ref(), nb2.as_ref()))
            .flatten();

        let map_values = map.probe_batch(
            probed_batch.num_rows(),
            &probed_key_columns,
            probed_side_hash_time,
            probed_side_search_time,
        )?;
        let mapped_indices = map.mapped_indices();

        if exact {
            self.as_mut()
                .process_candidates::<true>(
                    probed_batch.as_ref(),
                    mapped_indices,
                    &map_values,
                    probed_valids.as_ref(),
                    None,
                    probed_side_compare_time,
                    build_output_time,
                )
                .await?;
        } else {
            self.as_mut()
                .process_candidates::<false>(
                    probed_batch.as_ref(),
                    mapped_indices,
                    &map_values,
                    probed_valids.as_ref(),
                    eq.as_ref(),
                    probed_side_compare_time,
                    build_output_time,
                )
                .await?;
        }
        Ok(())
    }

    async fn finish(mut self: Pin<&mut Self>, build_output_time: &Time) -> Result<()> {
        let _build_output_timer = build_output_time.timer();

        // output unjoined rows of probed side
        let map_joined = std::mem::take(&mut self.map_joined);
        if get_joiner(P).build_side_outer {
            let map_unjoined_indices = map_joined
                .into_iter()
                .enumerate()
                .filter(|(_, joined)| !joined)
                .map(|(idx, _)| idx as u32)
                .collect::<Vec<_>>();

            let pschema = match get_joiner(P).probe_side {
                L => &self.join_params.left_schema,
                R => &self.join_params.right_schema,
            };
            let bcol_indices = match get_joiner(P).probe_side {
                L => &self.join_params.projection.right,
                R => &self.join_params.projection.left,
            };

            let num_rows = map_unjoined_indices.len();
            let pprojection = match get_joiner(P).probe_side {
                L => &self.join_params.projection.left,
                R => &self.join_params.projection.right,
            };
            let pcols = pprojection
                .iter()
                .map(|&i| column(new_null_array(pschema.field(i).data_type(), num_rows)))
                .collect::<Vec<_>>();
            let bcols = self
                .map
                .gather_lazy_columns(bcol_indices, map_unjoined_indices.into())?;
            build_output_time
                .exclude_timer_async(self.as_mut().flush(pcols, bcols, num_rows))
                .await?;
        }
        Ok(())
    }

    fn can_early_stop(&self) -> bool {
        if !get_joiner(P).probe_side_outer {
            return self.map.is_all_nulls();
        }
        false
    }

    fn num_output_rows(&self) -> usize {
        self.output_rows.load(Relaxed)
    }
}
