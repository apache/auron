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
    array::{ArrayRef, Int32Array},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use criterion::{BenchmarkId, Criterion, black_box, criterion_group, criterion_main};
use datafusion::physical_expr::{PhysicalExprRef, expressions::Column};
use datafusion::physical_plan::metrics::Time;
use datafusion_ext_plans::joins::join_hash_map::{
    JoinHashMap, create_join_hash_map_from_data_batch,
};

const PROBE_SIZE: usize = 4096;

fn make_map(build_size: usize) -> Arc<dyn JoinHashMap> {
    let values: Vec<i32> = (0..build_size as i32).collect();
    let array = Arc::new(Int32Array::from(values));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(schema, vec![array as ArrayRef]).expect("build batch");
    let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
    create_join_hash_map_from_data_batch(batch, &[key]).expect("build map")
}

fn make_probe_keys(build_size: usize, hit_rate: f64) -> Vec<ArrayRef> {
    let values: Vec<i32> = (0..PROBE_SIZE)
        .map(|i| {
            let cumulative = ((i + 1) as f64 * hit_rate) as usize;
            let prev = (i as f64 * hit_rate) as usize;
            if cumulative > prev {
                (i % build_size) as i32
            } else {
                (build_size + 0x0010_0000 + i) as i32
            }
        })
        .collect();
    vec![Arc::new(Int32Array::from(values))]
}

fn bench_probe_batch(c: &mut Criterion) {
    let build_sizes: &[(&str, usize)] = &[
        ("build=5M", 5_000_000),
        ("build=10M", 10_000_000),
        ("build=20M", 20_000_000),
    ];
    let hit_rates: &[(&str, f64)] = &[("hit=0%", 0.0), ("hit=50%", 0.5), ("hit=100%", 1.0)];
    let mut group = c.benchmark_group("JoinHashMap::probe_batch");
    for &(size_label, build_size) in build_sizes {
        let map = make_map(build_size);
        for &(rate_label, hit_rate) in hit_rates {
            let probe = make_probe_keys(build_size, hit_rate);
            let hash_time = Time::new();
            let search_time = Time::new();
            let label = format!("{size_label}/{rate_label}");
            group.bench_with_input(BenchmarkId::from_parameter(&label), &label, |b, _| {
                b.iter(|| {
                    map.probe_batch(PROBE_SIZE, black_box(&probe), &hash_time, &search_time)
                        .expect("probe map")
                });
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_probe_batch);
criterion_main!(benches);
