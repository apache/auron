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
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use arrow::{
    array::{ArrayRef, BooleanArray, Int32Array, UInt32Array},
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
            ColumnBatch, LazyBatch, LazyBatchRef, LazyColumnRef, column, evaluate_columns,
            take_lazy_columns,
        },
        timer_helper::TimerHelper,
    },
    joins::{
        JoinParams,
        bhj::{
            ProbeSide, filter_cols, filter_rows_indexed,
            semi_join::{
                ProbeSide::{L, R},
                SemiMode::{Anti, Existence, Semi},
            },
        },
        join_hash_map::{JoinHashMap, MapValue},
    },
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SemiMode {
    Semi,
    Anti,
    Existence,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JoinerParams {
    probe_side: ProbeSide,
    /// Whether the probe side is the outer side of this semi/anti/existence join.
    ///
    /// For a left semi, left anti, or existence join the left side is the outer
    /// side, so this is true when the probe side is also left. For a right
    /// semi or right anti join the right side is the outer side.
    is_probe_on_outer_side: bool,
    mode: SemiMode,
}

impl JoinerParams {
    const fn new(probe_side: ProbeSide, is_probe_on_outer_side: bool, mode: SemiMode) -> Self {
        Self {
            probe_side,
            is_probe_on_outer_side,
            mode,
        }
    }
}

const LEFT_PROBED_LEFT_SEMI: i32 = 1;
const LEFT_PROBED_LEFT_ANTI: i32 = 2;
const LEFT_PROBED_RIGHT_SEMI: i32 = 3;
const LEFT_PROBED_RIGHT_ANTI: i32 = 4;
const LEFT_PROBED_EXISTENCE: i32 = 5;
const RIGHT_PROBED_LEFT_SEMI: i32 = 6;
const RIGHT_PROBED_LEFT_ANTI: i32 = 7;
const RIGHT_PROBED_RIGHT_SEMI: i32 = 8;
const RIGHT_PROBED_RIGHT_ANTI: i32 = 9;
const RIGHT_PROBED_EXISTENCE: i32 = 0;

pub type LProbedLeftSemiJoiner = SemiJoiner<LEFT_PROBED_LEFT_SEMI>;
pub type LProbedLeftAntiJoiner = SemiJoiner<LEFT_PROBED_LEFT_ANTI>;
pub type LProbedRightSemiJoiner = SemiJoiner<LEFT_PROBED_RIGHT_SEMI>;
pub type LProbedRightAntiJoiner = SemiJoiner<LEFT_PROBED_RIGHT_ANTI>;
pub type LProbedExistenceJoiner = SemiJoiner<LEFT_PROBED_EXISTENCE>;
pub type RProbedLeftSemiJoiner = SemiJoiner<RIGHT_PROBED_LEFT_SEMI>;
pub type RProbedLeftAntiJoiner = SemiJoiner<RIGHT_PROBED_LEFT_ANTI>;
pub type RProbedRightSemiJoiner = SemiJoiner<RIGHT_PROBED_RIGHT_SEMI>;
pub type RProbedRightAntiJoiner = SemiJoiner<RIGHT_PROBED_RIGHT_ANTI>;
pub type RProbedExistenceJoiner = SemiJoiner<RIGHT_PROBED_EXISTENCE>;

const fn get_joiner(p: i32) -> JoinerParams {
    match p {
        LEFT_PROBED_LEFT_SEMI => JoinerParams::new(L, true, Semi),
        LEFT_PROBED_LEFT_ANTI => JoinerParams::new(L, true, Anti),
        LEFT_PROBED_RIGHT_SEMI => JoinerParams::new(L, false, Semi),
        LEFT_PROBED_RIGHT_ANTI => JoinerParams::new(L, false, Anti),
        LEFT_PROBED_EXISTENCE => JoinerParams::new(L, true, Existence),
        RIGHT_PROBED_LEFT_SEMI => JoinerParams::new(R, false, Semi),
        RIGHT_PROBED_LEFT_ANTI => JoinerParams::new(R, false, Anti),
        RIGHT_PROBED_RIGHT_SEMI => JoinerParams::new(R, true, Semi),
        RIGHT_PROBED_RIGHT_ANTI => JoinerParams::new(R, true, Anti),
        RIGHT_PROBED_EXISTENCE => JoinerParams::new(R, false, Existence),
        _ => unreachable!(),
    }
}

pub struct SemiJoiner<const P: i32> {
    join_params: JoinParams,
    output_sender: Arc<WrappedLazyBatchSender>,
    map_joined: BitVec,
    map: Arc<dyn JoinHashMap>,
    output_rows: AtomicUsize,
}

impl<const P: i32> SemiJoiner<P> {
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

    /// Accumulate match bits across candidate chunks, including chunks that
    /// split a row.
    fn filter_joined(
        &self,
        probed_batch: &dyn LazyBatch,
        probe_indices: &mut Vec<u32>,
        build_indices: &mut Vec<u32>,
        probed_joined: &mut BitVec,
        map_joined: &mut BitVec,
    ) -> Result<()> {
        if probe_indices.is_empty() {
            return Ok(());
        }
        let Some(filter) = &self.join_params.residual_filter else {
            return Ok(());
        };
        let matched = match filter_rows_indexed(
            filter,
            get_joiner(P).probe_side,
            probed_batch,
            self.map.as_ref(),
            probe_indices,
            build_indices,
        )? {
            Some(matched) => matched,
            None => {
                let (cols, _) = filter_cols(
                    filter,
                    get_joiner(P).probe_side,
                    probed_batch,
                    self.map.as_ref(),
                    probe_indices,
                    build_indices,
                )?;
                filter.apply_rows(cols, probe_indices.len())?
            }
        };
        for i in matched {
            if get_joiner(P).is_probe_on_outer_side {
                probed_joined.set(probe_indices[i as usize] as usize, true);
            } else {
                map_joined.set(build_indices[i as usize] as usize, true);
            }
        }
        probe_indices.clear();
        build_indices.clear();
        Ok(())
    }

    fn process_candidates<const EXACT: bool>(
        &self,
        probed_batch: &dyn LazyBatch,
        mapped_indices: &[u32],
        map_is_empty: bool,
        map_has_null_keys: bool,
        map_values: &[MapValue],
        probed_valids: Option<&NullBuffer>,
        eq: Option<&EqComparator>,
        probed_joined: &mut BitVec,
        map_joined: &mut BitVec,
    ) -> Result<()> {
        let has_filter = self.join_params.residual_filter.is_some();
        // With a residual filter and build-side output (probe is not on the
        // outer side), a build row's match bit is monotonic (false -> true) and
        // its output is decided at its first match: semi joins emit it, anti
        // joins drop it. Later probe candidates for such a row can be skipped
        // before key comparison and filter evaluation. Rows whose filter
        // evaluated false/null are not marked and stay eligible for later probe
        // rows. Skipping only drops evaluations whose result cannot change any
        // output row, so the output set is unchanged even for non-deterministic
        // filters; only side effects or error propagation of the skipped
        // evaluations can differ, consistent with the existing probe-side
        // early stop below.
        let skip_joined_build_rows =
            !get_joiner(P).is_probe_on_outer_side && matches!(get_joiner(P).mode, Semi | Anti);
        let batch_size = self.join_params.batch_size.max(1);
        let (mut probe_indices, mut build_indices): (Vec<u32>, Vec<u32>) = (vec![], vec![]);

        for row_idx in 0..probed_batch.num_rows() {
            let key_is_valid = probed_valids
                .as_ref()
                .map(|nb| nb.is_valid(row_idx))
                .unwrap_or(true);
            if get_joiner(P).mode == Anti
                && get_joiner(P).is_probe_on_outer_side
                && !map_is_empty
                && (!key_is_valid || map_has_null_keys)
                && self.join_params.is_null_aware_anti_join
            {
                probed_joined.set(row_idx, true);
                continue;
            }
            if key_is_valid {
                let map_value = map_values[row_idx];

                if has_filter {
                    let single = [map_value.get_single()];
                    let candidates = if map_value.is_single() {
                        single.as_slice()
                    } else if map_value.is_range() {
                        map_value.get_range(mapped_indices)
                    } else {
                        &[]
                    };
                    for &map_idx in candidates {
                        if get_joiner(P).is_probe_on_outer_side && probed_joined[row_idx] {
                            break;
                        }
                        if skip_joined_build_rows && map_joined[map_idx as usize] {
                            // already matched: its output is decided, so skip
                            // this build row's remaining probe candidates
                            continue;
                        }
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
                            self.filter_joined(
                                probed_batch,
                                &mut probe_indices,
                                &mut build_indices,
                                probed_joined,
                                map_joined,
                            )?;
                        }
                    }
                    continue;
                }

                match map_value {
                    map_value if map_value.is_single() => {
                        let map_idx = map_value.get_single();
                        if EXACT
                            || likely!(
                                eq.expect("general join comparator")
                                    .eq(row_idx, map_idx as usize)
                            )
                        {
                            if get_joiner(P).is_probe_on_outer_side {
                                probed_joined.set(row_idx, true);
                            } else {
                                map_joined.set(map_idx as usize, true);
                            }
                        }
                    }
                    map_value if map_value.is_range() => {
                        let range = map_value.get_range(mapped_indices);
                        let mut eqs = range.iter().filter(|&map_idx| {
                            EXACT
                                || likely!(
                                    eq.expect("general join comparator")
                                        .eq(row_idx, *map_idx as usize)
                                )
                        });

                        if let Some(&map_idx) = eqs.next() {
                            if get_joiner(P).is_probe_on_outer_side {
                                probed_joined.set(row_idx, true);
                            } else if !map_joined[map_idx as usize] {
                                map_joined.set(map_idx as usize, true);
                                for &map_idx in eqs {
                                    map_joined.set(map_idx as usize, true);
                                }
                                // otherwise all map records with this key
                                // should
                                // have already been joined
                            }
                        }
                    }
                    _ => {} // map_value.is_empty()
                }
            }
        }

        self.filter_joined(
            probed_batch,
            &mut probe_indices,
            &mut build_indices,
            probed_joined,
            map_joined,
        )?;

        Ok(())
    }

    async fn flush(&self, cols: Vec<LazyColumnRef>, num_rows: usize) -> Result<()> {
        let output_batch =
            ColumnBatch::try_new(self.join_params.projection.schema.clone(), cols, num_rows)?;
        self.output_rows.fetch_add(output_batch.num_rows(), Relaxed);
        self.output_sender.send(output_batch).await;
        Ok(())
    }
}

#[async_trait]
impl<const P: i32> Joiner for SemiJoiner<P> {
    async fn join(
        mut self: Pin<&mut Self>,
        probed_batch: LazyBatchRef,
        probed_side_hash_time: &Time,
        probed_side_search_time: &Time,
        probed_side_compare_time: &Time,
        build_output_time: &Time,
    ) -> Result<()> {
        if get_joiner(P).mode == Anti && get_joiner(P).is_probe_on_outer_side && self.map.is_empty()
        {
            let _build_output_timer = build_output_time.timer();
            let pprojected = match get_joiner(P).probe_side {
                L => &self.join_params.projection.left,
                R => &self.join_params.projection.right,
            }
            .iter()
            .map(|&i| probed_batch.get_column(i))
            .collect::<Result<Vec<_>>>()?;
            return build_output_time
                .exclude_timer_async(self.flush(pprojected, probed_batch.num_rows()))
                .await;
        }

        let mut probed_joined = bitvec![0; probed_batch.num_rows()];
        let map_joined = unsafe {
            // safety: ignore r/w conflicts with self.map
            std::mem::transmute::<_, &mut BitVec>(&mut self.map_joined)
        };

        let probed_key_columns = self.create_probed_key_columns(probed_batch.as_ref())?;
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
        let map_is_empty = map.is_empty();
        let map_has_null_keys = map.has_null_keys();

        let _probed_side_compare_timer = probed_side_compare_time.timer();

        if exact {
            self.process_candidates::<true>(
                probed_batch.as_ref(),
                mapped_indices,
                map_is_empty,
                map_has_null_keys,
                &map_values,
                probed_valids.as_ref(),
                None,
                &mut probed_joined,
                map_joined,
            )?;
        } else {
            self.process_candidates::<false>(
                probed_batch.as_ref(),
                mapped_indices,
                map_is_empty,
                map_has_null_keys,
                &map_values,
                probed_valids.as_ref(),
                eq.as_ref(),
                &mut probed_joined,
                map_joined,
            )?;
        }

        if get_joiner(P).is_probe_on_outer_side {
            probed_side_compare_time
                .exclude_timer_async(async {
                    let _build_output_timer = build_output_time.timer();
                    let pprojected = match get_joiner(P).probe_side {
                        L => &self.join_params.projection.left,
                        R => &self.join_params.projection.right,
                    }
                    .iter()
                    .map(|&i| probed_batch.get_column(i))
                    .collect::<Result<Vec<_>>>()?;
                    let (pcols, num_rows) = match get_joiner(P).mode {
                        Semi | Anti => {
                            let probed_indices = probed_joined
                                .into_iter()
                                .enumerate()
                                .filter(|(_, joined)| (get_joiner(P).mode == Semi) ^ !joined)
                                .map(|(idx, _)| idx as i32)
                                .collect::<Int32Array>();
                            let num_rows = probed_indices.len();
                            let pcols = if num_rows == probed_batch.num_rows() {
                                pprojected
                            } else {
                                take_lazy_columns(&pprojected, &probed_indices)?
                            };
                            (pcols, num_rows)
                        }
                        Existence => {
                            let num_rows = probed_joined.len();
                            let exists_col = Arc::new(BooleanArray::from(
                                probed_joined.into_iter().collect::<Vec<_>>(),
                            ));
                            let mut cols = pprojected;
                            if let Some(pos) = self.join_params.projection.existence_output {
                                cols.insert(pos, column(exists_col));
                            }
                            (cols, num_rows)
                        }
                    };
                    build_output_time
                        .exclude_timer_async(self.as_mut().flush(pcols, num_rows))
                        .await
                })
                .await?;
        }
        Ok(())
    }

    async fn finish(mut self: Pin<&mut Self>, build_output_time: &Time) -> Result<()> {
        if !get_joiner(P).is_probe_on_outer_side {
            let _build_output_timer = build_output_time.timer();
            let map_joined = std::mem::take(&mut self.map_joined);
            let bcol_indices = match get_joiner(P).probe_side {
                L => &self.join_params.projection.right,
                R => &self.join_params.projection.left,
            };
            let (pcols, num_rows) = match get_joiner(P).mode {
                Semi | Anti => {
                    let map_indices = map_joined
                        .into_iter()
                        .enumerate()
                        .filter(|(_, joined)| (get_joiner(P).mode == Semi) ^ !joined)
                        .map(|(idx, _)| idx as u32)
                        .collect::<Vec<_>>();
                    let num_rows = map_indices.len();
                    (
                        self.map
                            .gather_lazy_columns(bcol_indices, map_indices.into())?,
                        num_rows,
                    )
                }
                Existence => {
                    let num_rows = map_joined.len();
                    let exists_col = Arc::new(BooleanArray::from(
                        map_joined.into_iter().collect::<Vec<_>>(),
                    ));
                    let all_indices: Vec<u32> = (0..num_rows as u32).collect();
                    let mut cols = self
                        .map
                        .gather_lazy_columns(bcol_indices, all_indices.into())?;
                    if let Some(pos) = self.join_params.projection.existence_output {
                        cols.insert(pos, column(exists_col));
                    }
                    (cols, num_rows)
                }
            };
            build_output_time
                .exclude_timer_async(self.as_mut().flush(pcols, num_rows))
                .await?;
        }
        Ok(())
    }

    fn can_early_stop(&self) -> bool {
        if self.join_params.is_null_aware_anti_join
            && get_joiner(P).mode == Anti
            && get_joiner(P).is_probe_on_outer_side
            && self.map.has_null_keys()
        {
            return true;
        }
        if !get_joiner(P).is_probe_on_outer_side && self.map_joined.all() {
            // semi join: the hash map is the outer side and all items are joined
            return true;
        }
        false
    }

    fn num_output_rows(&self) -> usize {
        self.output_rows.load(Relaxed)
    }
}
