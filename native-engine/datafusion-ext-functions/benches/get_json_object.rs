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

use std::{hint::black_box, sync::Arc};

use arrow::{
    array::{ArrayRef, StringArray},
    datatypes::{DataType, Field},
};
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datafusion::{
    common::{Result, ScalarValue},
    logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl},
};
use datafusion_ext_functions::spark_get_json_object::{
    JsonDialect, SparkParseJson, spark_get_parsed_json_object,
};

const PATHS: [&str; 2] = ["$.event.id", "$.event.kind"];
const ROWS: usize = 2048;

fn extract(
    parser: &SparkParseJson,
    args: &ScalarFunctionArgs,
    paths: &[ColumnarValue],
) -> Result<Vec<ArrayRef>> {
    let parsed = parser.invoke_with_args(args.clone())?;
    paths
        .iter()
        .map(|path| spark_get_parsed_json_object(&[parsed.clone(), path.clone()])?.into_array(ROWS))
        .collect()
}

fn batch_with(extra_fields: impl Fn(usize) -> String) -> StringArray {
    StringArray::from_iter_values((0..ROWS).map(|id| {
        let kind = ["click", "view", "purchase"][id % 3];
        let extra = extra_fields(id);
        format!(r#"{{"event":{{"id":{id},{extra}"kind":"{kind}"}}}}"#)
    }))
}

fn bench_get_json_object(c: &mut Criterion) {
    let dense = batch_with(|_| String::new());
    let telemetry = |count| {
        batch_with(|row| {
            let sensors = (0..count)
                .map(|sensor| {
                    let value = (sensor + row) % 80;
                    format!(r#""sensor_{sensor}":{{"readings":[{value},24,26],"unit":"celsius"}}"#)
                })
                .collect::<Vec<_>>()
                .join(",");
            format!(r#""telemetry":{{{sensors}}},"#)
        })
    };
    let sentence = "Client requested the current inventory for this region. ";
    let text = sentence.repeat(8192 / sentence.len());
    let wide_text = batch_with(|row| {
        ["request", "response", "audit", "trace"]
            .map(|field| format!(r#""{field}":"{row} {text}","#))
            .concat()
    });
    let paths = PATHS.map(|path| ColumnarValue::Scalar(ScalarValue::from(path)));
    let eager = SparkParseJson::default();
    let selective = SparkParseJson::with_paths(PATHS.map(|path| (path, JsonDialect::Spark)).into());
    let mut group = c.benchmark_group("get_json_object");
    for (shape, json) in [
        ("dense", dense),
        ("sparse_small", telemetry(5)),
        ("sparse", telemetry(64)),
        ("sparse_wide_text", wide_text),
    ] {
        group.throughput(Throughput::Bytes(json.value_data().len() as u64));
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(json))],
            arg_fields: vec![Arc::new(Field::new("json", DataType::Utf8, false))],
            number_rows: ROWS,
            return_field: Arc::new(Field::new("parsed", DataType::Binary, true)),
            config_options: Default::default(),
        };
        let expected = extract(&eager, &args, &paths).expect("eager extraction");
        let actual = extract(&selective, &args, &paths).expect("selective extraction");
        for (expected, actual) in expected.iter().zip(&actual) {
            assert_eq!(expected.to_data(), actual.to_data());
        }
        for (mode, parser) in [("eager", &eager), ("selective", &selective)] {
            group.bench_function(BenchmarkId::new(shape, mode), |b| {
                b.iter(|| black_box(extract(parser, &args, &paths).expect("JSON extraction")));
            });
        }
    }
    group.finish();
}

criterion_group!(benches, bench_get_json_object);
criterion_main!(benches);
