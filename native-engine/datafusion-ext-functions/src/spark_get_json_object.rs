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

mod projection;

use std::{any::Any, borrow::Cow, fmt::Debug, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, StringArray, StringBuilder, StructArray, make_array,
        new_null_array,
    },
    datatypes::{DataType, Field, Fields},
    ffi::{FFI_ArrowArray, from_ffi_and_data_type},
};
use auron_jni_bridge::{conf, conf::BooleanConf, jni_call, jni_new_object, jni_new_string};
use datafusion::{
    common::{Result, ScalarValue},
    logical_expr::{ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility},
    physical_plan::ColumnarValue,
};
use datafusion_ext_commons::{arrow::ffi::export_ffi_array, downcast_any, uda::UserDefinedArray};
use projection::{BatchProjection, JsonProjection, ProjectedJson};
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

/// get_json_object(str, path) == get_parsed_json_object(parse_json(str), path)
pub fn spark_get_json_object(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let json_string_array = args[0].clone().into_array(1)?;

    let json_strings = json_string_array
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("Expected a StringArray");
    let path = match &args[1] {
        ColumnarValue::Scalar(ScalarValue::Utf8(str)) => match str {
            Some(path) => path,
            None => {
                return Ok(ColumnarValue::Array(new_null_array(
                    &DataType::Utf8,
                    json_strings.len(),
                )));
            }
        },
        _ => unreachable!("path should be ScalarValue"),
    };

    let evaluator = match GetJsonObjectEvaluator::try_new(path, JsonDialect::Spark) {
        Ok(evaluator) => evaluator,
        Err(_) => {
            return Ok(ColumnarValue::Array(new_null_array(
                &DataType::Utf8,
                json_strings.len(),
            )));
        }
    };

    let output = json_strings
        .iter()
        .map(|json_string| {
            json_string.and_then(|s| match evaluator.evaluate(s) {
                Ok(Some(matched)) => Some(matched),
                _ => None,
            })
        })
        .collect::<StringArray>();
    Ok(ColumnarValue::Array(Arc::new(output)))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkParseJson {
    signature: Signature,
    projection: Option<JsonProjection>,
}

impl Default for SparkParseJson {
    fn default() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
            projection: None,
        }
    }
}

impl SparkParseJson {
    pub fn with_paths(paths: Vec<(&str, JsonDialect)>) -> Self {
        Self {
            projection: JsonProjection::from_paths(paths),
            ..Self::default()
        }
    }
}

impl ScalarUDFImpl for SparkParseJson {
    fn name(&self) -> &str {
        "spark_ext_function_Spark_ParseJson"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Binary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let parsed = parse_json(&args.args, self.projection.as_ref())?;
        if matches!(&args.args[0], ColumnarValue::Scalar(_)) && args.number_rows != 1 {
            // Opaque JSON objects cannot become Binary scalars. Share the single
            // parsed value across the batch so DataFusion need not scalarize it.
            let array = parsed.into_array(1)?;
            let json = downcast_any!(array, UserDefinedArray)?;
            let value = json.iter().next().cloned().flatten();
            return Ok(ColumnarValue::Array(Arc::new(
                UserDefinedArray::from_items(DataType::Binary, vec![value; args.number_rows]),
            )));
        }
        Ok(parsed)
    }
}

pub fn spark_parse_json(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    parse_json(args, None)
}

fn parse_json(
    args: &[ColumnarValue],
    projection: Option<&JsonProjection>,
) -> Result<ColumnarValue> {
    let json_string_array = args[0].clone().into_array(1)?;

    // StringArray clones share the Arrow buffers. Projected rows keep this
    // single array alive while their ranges are used across filters and
    // projections.
    let json_strings = Arc::new(json_string_array.as_string::<i32>().clone());
    let fallback_enabled = conf::PARSE_JSON_ERROR_FALLBACK.value().unwrap_or(false);

    let mut batch_projection = BatchProjection::new(projection);
    let json_values: Vec<Option<Arc<dyn Any + Send + Sync + 'static>>> = (0..json_strings.len())
        .map(|row| {
            let parsed =
                parse_json_row(&json_strings, row, &mut batch_projection, fallback_enabled)?;
            Some(Arc::new(parsed) as Arc<dyn Any + Send + Sync>)
        })
        .collect();

    Ok(ColumnarValue::Array(Arc::new(
        UserDefinedArray::from_items(DataType::Binary, json_values),
    )))
}

fn parse_json_row(
    source: &Arc<StringArray>,
    row: usize,
    projection: &mut BatchProjection,
    fallback_enabled: bool,
) -> Option<ParsedJsonValue> {
    if source.is_null(row) {
        return None;
    }
    let s = source.value(row);
    if s.is_empty() {
        return None;
    }
    if let Some(value) = projection.parse(source, row) {
        return Some(ParsedJsonValue::Projected(value));
    }
    if let Ok(value) = sonic_rs::from_str(s) {
        Some(ParsedJsonValue::Sonic(value))
    } else if let Ok(value) = serde_json::from_str(s) {
        Some(ParsedJsonValue::SerdeJson(value))
    } else if fallback_enabled {
        Some(ParsedJsonValue::Fallback(s.to_owned()))
    } else {
        None
    }
}

pub fn spark_get_parsed_json_object(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    get_parsed_json_object(args, JsonDialect::Spark)
}

pub(crate) fn hive_get_parsed_json_object(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    get_parsed_json_object(args, JsonDialect::Hive)
}

fn get_parsed_json_object(args: &[ColumnarValue], dialect: JsonDialect) -> Result<ColumnarValue> {
    let json_array = args[0].clone().into_array(1)?;
    if matches!(&args[0], ColumnarValue::Scalar(scalar) if scalar.is_null()) {
        return Ok(ColumnarValue::Array(new_null_array(
            &DataType::Utf8,
            json_array.len(),
        )));
    }
    let json_array = downcast_any!(json_array, UserDefinedArray)?;

    let path_string = match &args[1] {
        ColumnarValue::Scalar(ScalarValue::Utf8(str)) => match str {
            Some(path) => path,
            None => {
                return Ok(ColumnarValue::Array(new_null_array(
                    &DataType::Utf8,
                    json_array.len(),
                )));
            }
        },
        _ => unreachable!("path should be ScalarValue"),
    };

    let evaluator = match GetJsonObjectEvaluator::try_new(path_string, dialect) {
        Ok(evaluator) => evaluator,
        Err(_) => {
            return Ok(ColumnarValue::Array(new_null_array(
                &DataType::Utf8,
                json_array.len(),
            )));
        }
    };

    let key = (path_string.as_str(), dialect);
    // Spark skips null object fields but renders an indexed null as "null".
    let keep_null = dialect == JsonDialect::Spark
        && matches!(
            evaluator.matchers.last(),
            Some(GetJsonObjectMatcher::Subscript(_))
        );
    let fallback_results = parse_fallback(path_string, json_array)?;
    let mut fallback_results_iter = fallback_results.iter();

    let output = StringArray::from_iter(json_array.iter().map(|value| {
        value.as_ref().and_then(|value| -> Option<Cow<str>> {
            let json_value = value
                .downcast_ref::<ParsedJsonValue>()
                .expect("Expected a ParsedJsonValue");
            match json_value {
                ParsedJsonValue::Projected(value) => match value.lookup(key, keep_null) {
                    Ok(result) => result,
                    Err(_) => evaluator
                        .evaluate(value.source())
                        .ok()
                        .flatten()
                        .map(Cow::Owned),
                },
                ParsedJsonValue::SerdeJson(v) => evaluator
                    .evaluate_with_value_serde_json(v)
                    .ok()
                    .unwrap_or(None)
                    .map(Cow::from),
                ParsedJsonValue::Sonic(v) => evaluator
                    .evaluate_with_value_sonic(v)
                    .ok()
                    .unwrap_or(None)
                    .map(Cow::from),
                ParsedJsonValue::Fallback(_) => fallback_results_iter
                    .next()
                    .expect("fallback result iterator must have a next element")
                    .map(Cow::from),
            }
        })
    }));
    Ok(ColumnarValue::Array(Arc::new(output)))
}

// this function is for json_tuple() usage, which can parse only top-level json
// fields
pub fn spark_get_parsed_json_simple_field(
    parsed_json_array: &ArrayRef,
    field: &String,
) -> Result<ArrayRef> {
    let json_array = downcast_any!(parsed_json_array, UserDefinedArray)?;
    let fallback_results = parse_fallback(field, json_array)?;
    let mut fallback_results_iter = fallback_results.iter();

    let output = StringArray::from_iter(json_array.iter().map(|value| {
        value.as_ref().and_then(|value| {
            let json_value = value
                .downcast_ref::<ParsedJsonValue>()
                .expect("Expected a ParsedJsonValue");
            match json_value {
                ParsedJsonValue::Projected(value) => {
                    let object = sonic_rs::from_str::<sonic_rs::Value>(value.source()).ok()?;
                    sonic_value_to_string(object.as_object()?.get(field)?)
                        .ok()?
                        .map(Cow::Owned)
                }
                ParsedJsonValue::SerdeJson(v) => v
                    .as_object()
                    .and_then(|object| object.get(field))
                    .and_then(|v| serde_json_value_to_string(v).unwrap_or_default())
                    .map(Cow::from),
                ParsedJsonValue::Sonic(v) => v
                    .as_object()
                    .and_then(|object| object.get(field))
                    .and_then(|v| sonic_value_to_string(v).unwrap_or_default())
                    .map(Cow::from),
                ParsedJsonValue::Fallback(_) => fallback_results_iter
                    .next()
                    .expect("fallback result iterator must have a next element")
                    .map(Cow::from),
            }
        })
    }));
    Ok(Arc::new(output))
}

fn parse_fallback(json_path: &str, json_array: &UserDefinedArray) -> Result<StringArray> {
    let fallback_results = if !conf::PARSE_JSON_ERROR_FALLBACK.value().unwrap_or(false) {
        StringArray::new_null(0)
    } else {
        let mut fallback_jsons_array = StringBuilder::new();
        for json in json_array.iter().flat_map(|value| {
            value.as_ref().and_then(|value| -> Option<&str> {
                let json_value = value
                    .downcast_ref::<ParsedJsonValue>()
                    .expect("Expected a ParsedJsonValue");
                if let ParsedJsonValue::Fallback(json) = json_value {
                    return Some(json.as_ref());
                }
                None
            })
        }) {
            fallback_jsons_array.append_value(json);
        }
        let fallback_jsons_array = fallback_jsons_array.finish();

        if fallback_jsons_array.is_empty() {
            StringArray::new_null(0)
        } else {
            let single_field = Fields::from(vec![Field::new("", DataType::Utf8, false)]);
            let json_path = jni_new_string!(json_path)?;
            let fallback_wrapper = jni_new_object!(AuronJsonFallbackWrapper(json_path.as_obj()))?;
            let export_array = StructArray::new(
                single_field.clone(),
                vec![Arc::new(fallback_jsons_array)],
                None,
            );
            let mut ffi_export_array = export_ffi_array(&export_array);
            let mut ffi_import_array = FFI_ArrowArray::empty();
            jni_call!(AuronJsonFallbackWrapper(fallback_wrapper.as_obj()).parseJsons(
                &mut ffi_export_array as *mut FFI_ArrowArray as i64,
                &mut ffi_import_array as *mut FFI_ArrowArray as i64,
            ) -> ())?;
            let import_array = unsafe {
                // safety: use arrow-ffi
                from_ffi_and_data_type(ffi_import_array, DataType::Struct(single_field.clone()))?
            };
            let result_array = make_array(import_array.child_data()[0].clone());
            result_array.as_string().clone()
        }
    };
    Ok(fallback_results)
}

#[derive(Debug)]
enum ParsedJsonValue {
    SerdeJson(serde_json::Value),
    Sonic(sonic_rs::Value),
    Projected(ProjectedJson),
    Fallback(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum JsonDialect {
    Spark,
    Hive,
}

#[derive(Debug)]
enum GetJsonObjectError {
    InvalidJsonPath,
    InvalidInput,
}

struct GetJsonObjectEvaluator {
    dialect: JsonDialect,
    matchers: Vec<GetJsonObjectMatcher>,
}

impl GetJsonObjectEvaluator {
    fn try_new(json_path: &str, dialect: JsonDialect) -> Result<Self, GetJsonObjectError> {
        use GetJsonObjectError::InvalidJsonPath;
        use GetJsonObjectMatcher::{Child, Subscript, SubscriptAll};

        fn trim_spark_whitespace(s: &str) -> &str {
            // Spark's \s also matches vertical tabs.
            s.trim_start_matches(|c: char| c.is_ascii_whitespace() || c == '\u{000B}')
        }

        let spark = dialect == JsonDialect::Spark;
        let mut path = json_path.strip_prefix('$').ok_or(InvalidJsonPath)?;
        let mut matchers = Vec::new();
        while !path.is_empty() {
            if let Some(rest) = path.strip_prefix('.') {
                if spark && rest.starts_with('*') {
                    return Err(InvalidJsonPath);
                }
                path = if spark {
                    trim_spark_whitespace(rest)
                } else {
                    rest.trim_start_matches(' ')
                };
                if !spark && path.starts_with('[') {
                    continue; // Hive accepts $.aaa.[0].xxx
                }
                let end = path.find(['.', '[']).unwrap_or(path.len());
                if end == 0 {
                    return Err(InvalidJsonPath);
                }
                matchers.push(Child(path[..end].to_owned()));
                path = &path[end..];
            } else if spark && let Some(rest) = trim_spark_whitespace(path).strip_prefix("['") {
                // Spark skips whitespace before a quoted field, but not before an index.
                let (key, tail) = rest.split_once('\'').ok_or(InvalidJsonPath)?;
                let trimmed_key = trim_spark_whitespace(key);
                if key == "*" || key.contains('?') || trimmed_key.is_empty() {
                    return Err(InvalidJsonPath);
                }
                matchers.push(Child(trimmed_key.to_owned()));
                path = tail.strip_prefix(']').ok_or(InvalidJsonPath)?;
            } else if let Some(rest) = path.strip_prefix('[') {
                let (index, tail) = rest.split_once(']').ok_or(InvalidJsonPath)?;
                if index == "*" || (!spark && index.is_empty()) {
                    matchers.push(SubscriptAll);
                } else {
                    let index = if spark {
                        trim_spark_whitespace(index)
                    } else {
                        index
                    };
                    if spark && !index.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(InvalidJsonPath);
                    }
                    matchers.push(Subscript(index.parse().map_err(|_| InvalidJsonPath)?));
                }
                path = tail;
            } else if spark && trim_spark_whitespace(path).is_empty() {
                break;
            } else {
                return Err(InvalidJsonPath);
            }
        }
        Ok(Self { dialect, matchers })
    }

    fn evaluate(&self, json_str: &str) -> std::result::Result<Option<String>, GetJsonObjectError> {
        // first try parsing with sonic-rs and fail-backing to serde-json
        if let Ok(root_value) = sonic_rs::from_str::<sonic_rs::Value>(json_str)
            && let Ok(v) = self.evaluate_with_value_sonic(&root_value)
        {
            return Ok(v);
        }
        if let Ok(root_value) = serde_json::from_str::<serde_json::Value>(json_str)
            && let Ok(v) = self.evaluate_with_value_serde_json(&root_value)
        {
            return Ok(v);
        }
        Err(GetJsonObjectError::InvalidInput)
    }

    fn evaluate_with_value_serde_json(
        &self,
        root_value: &serde_json::Value,
    ) -> std::result::Result<Option<String>, GetJsonObjectError> {
        if self.dialect == JsonDialect::Spark {
            return SparkJson::Serde(root_value).evaluate(&self.matchers);
        }
        let mut root_value: Cow<serde_json::Value> = Cow::Borrowed(root_value);
        let mut value = root_value.as_ref();
        for matcher in &self.matchers {
            match matcher.evaluate_serde_json(value) {
                Cow::Borrowed(evaluated) => {
                    value = evaluated;
                }
                Cow::Owned(evaluated) => {
                    root_value = Cow::Owned(evaluated);
                    value = root_value.as_ref();
                }
            }
        }
        serde_json_value_to_string(value)
    }

    fn evaluate_with_value_sonic(
        &self,
        root_value: &sonic_rs::Value,
    ) -> std::result::Result<Option<String>, GetJsonObjectError> {
        if self.dialect == JsonDialect::Spark {
            return SparkJson::Sonic(root_value).evaluate(&self.matchers);
        }
        let mut root_value: Cow<sonic_rs::Value> = Cow::Borrowed(root_value);
        let mut value = root_value.as_ref();
        for matcher in &self.matchers {
            match matcher.evaluate_sonic(value) {
                Cow::Borrowed(evaluated) => {
                    value = evaluated;
                }
                Cow::Owned(evaluated) => {
                    root_value = Cow::Owned(evaluated);
                    value = root_value.as_ref();
                }
            }
        }
        sonic_value_to_string(value)
    }
}

#[derive(Clone, Copy)]
enum SparkJson<'a> {
    Serde(&'a serde_json::Value),
    Sonic(&'a sonic_rs::Value),
}

#[derive(Clone, Copy, PartialEq)]
enum WriteStyle {
    Raw,
    Quoted,
    Flatten,
}

impl<'a> SparkJson<'a> {
    fn evaluate(self, path: &[GetJsonObjectMatcher]) -> Result<Option<String>, GetJsonObjectError> {
        let mut out = Vec::new();
        if !self.write_path(path, WriteStyle::Raw, &mut out)? {
            return Ok(None);
        }
        String::from_utf8(out)
            .map(Some)
            .map_err(|_| GetJsonObjectError::InvalidInput)
    }

    fn write_path(
        mut self,
        mut path: &[GetJsonObjectMatcher],
        mut style: WriteStyle,
        out: &mut Vec<u8>,
    ) -> Result<bool, GetJsonObjectError> {
        use GetJsonObjectMatcher::{Child, Subscript, SubscriptAll};
        use WriteStyle::{Flatten, Quoted, Raw};

        while let Some((step, rest)) = path.split_first() {
            // Null fields are skipped, but an indexed JSON null is a match.
            let next = match (self, step) {
                (Self::Serde(v), Child(key)) => v
                    .get(key.as_str())
                    .filter(|v| !v.is_null())
                    .map(Self::Serde),
                (Self::Sonic(v), Child(key)) => {
                    let Some(object) = v.as_object() else {
                        return Ok(false);
                    };
                    // Spark stops at the first occurrence that matches the remaining path.
                    let start = out.len();
                    for (name, child) in object {
                        if name != key || child.is_null() {
                            continue;
                        }
                        let before = out.len();
                        let matched = Self::Sonic(child).write_path(rest, style, out)?;
                        // An earlier wildcard may have written [] without matching.
                        if before > start && out.len() > before {
                            out.insert(before, if style == Raw { b' ' } else { b',' });
                        }
                        if matched {
                            return Ok(true);
                        }
                    }
                    return Ok(false);
                }
                (Self::Serde(v), Subscript(i)) => v.get(*i).map(Self::Serde),
                (Self::Sonic(v), Subscript(i)) => v.get(*i).map(Self::Sonic),
                (_, SubscriptAll) => break,
            };
            let Some(next) = next else {
                return Ok(false);
            };
            if matches!(step, Subscript(_)) && matches!(rest.first(), Some(SubscriptAll)) {
                style = Quoted;
            }
            self = next;
            path = rest;
        }

        if (!path.is_empty() || style == Flatten)
            && let Some(items) = self.elements()
        {
            // A single wildcard unwraps one match. Consecutive wildcards flatten nested arrays.
            let (suffix, child_style, wrap) = match (path, style) {
                ([SubscriptAll, SubscriptAll, rest @ ..], _) => (rest, Flatten, true),
                ([SubscriptAll, rest @ ..], Raw) => (rest, Quoted, false),
                ([SubscriptAll, rest @ ..], _) => (rest, style, style == Quoted),
                _ => (path, Flatten, false),
            };
            let start = out.len();
            let mut count = 0;
            for item in items {
                let before = out.len();
                if item.write_path(suffix, child_style, out)? {
                    count += 1;
                }
                // A nested wildcard can emit [] without matching any elements.
                if out.len() > before {
                    out.push(b',');
                }
            }
            // Spark discards a buffered wildcard result when no element matched.
            if !wrap && count == 0 {
                out.truncate(start);
                return Ok(false);
            }
            if out.len() > start {
                out.pop();
            }
            if wrap || (!path.is_empty() && count > 1) {
                out.insert(start, b'[');
                out.push(b']');
            }
            return Ok(count > 0);
        }
        if !path.is_empty() {
            return Ok(false);
        }

        if style == Raw {
            let text = match self {
                Self::Serde(v) => v.as_str(),
                Self::Sonic(v) => v.as_str(),
            };
            if let Some(text) = text {
                out.extend_from_slice(text.as_bytes());
                return Ok(true);
            }
        }
        match self {
            Self::Serde(v) => {
                serde_json::to_writer(out, v).map_err(|_| GetJsonObjectError::InvalidInput)?
            }
            Self::Sonic(v) => {
                sonic_rs::to_writer(out, v).map_err(|_| GetJsonObjectError::InvalidInput)?
            }
        }
        Ok(true)
    }

    fn elements(self) -> Option<impl Iterator<Item = Self>> {
        use itertools::Either;
        match self {
            Self::Serde(v) => Some(Either::Left(v.as_array()?.iter().map(Self::Serde))),
            Self::Sonic(v) => Some(Either::Right(v.as_array()?.iter().map(Self::Sonic))),
        }
    }
}

fn serde_json_value_to_string(
    value: &serde_json::Value,
) -> std::result::Result<Option<String>, GetJsonObjectError> {
    match value {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::String(string) => Ok(Some(string.to_string())),
        serde_json::Value::Number(number) => Ok(Some(number.to_string())),
        serde_json::Value::Bool(b) => Ok(Some(b.to_string())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => serde_json::to_string(value)
            .map(Some)
            .map_err(|_| GetJsonObjectError::InvalidInput),
    }
}

fn sonic_value_to_string(
    value: &sonic_rs::Value,
) -> std::result::Result<Option<String>, GetJsonObjectError> {
    match value.get_type() {
        sonic_rs::JsonType::Null => Ok(None),
        sonic_rs::JsonType::String => Ok(value.as_str().map(|v| v.to_string())),
        sonic_rs::JsonType::Number => Ok(value.as_number().map(|v| v.to_string())),
        sonic_rs::JsonType::Boolean => Ok(value.as_bool().map(|v| v.to_string())),
        _ => sonic_rs::to_string(value)
            .map(Some)
            .map_err(|_| GetJsonObjectError::InvalidInput),
    }
}

#[derive(Debug, PartialEq)]
enum GetJsonObjectMatcher {
    Child(String),
    Subscript(usize),
    SubscriptAll,
}

impl GetJsonObjectMatcher {
    fn evaluate_serde_json<'a>(&self, value: &'a serde_json::Value) -> Cow<'a, serde_json::Value> {
        match self {
            GetJsonObjectMatcher::Child(child) => {
                if let serde_json::Value::Object(object) = value {
                    return match object.get(child) {
                        Some(child) => Cow::Borrowed(child),
                        None => Cow::Owned(serde_json::Value::Null),
                    };
                } else if let serde_json::Value::Array(array) = value {
                    let vs = array
                        .iter()
                        .map(|item| {
                            if let serde_json::Value::Object(object) = item {
                                match object.get(child) {
                                    Some(v) => v.clone(),
                                    None => serde_json::Value::Null,
                                }
                            } else {
                                serde_json::Value::Null
                            }
                        })
                        .filter(|r| !r.is_null())
                        .flat_map(|r| {
                            // keep consistent with hive UDFJson
                            let iter: Box<dyn Iterator<Item = serde_json::Value>> = match r {
                                serde_json::Value::Array(array) => Box::new(array.into_iter()),
                                other => Box::new(std::iter::once(other)),
                            };
                            iter
                        })
                        .collect::<Vec<_>>();

                    if vs.is_empty() {
                        return Cow::Owned(serde_json::Value::Null);
                    }
                    return Cow::Owned(serde_json::Value::Array(vs));
                }
            }
            GetJsonObjectMatcher::Subscript(index) => {
                if let serde_json::Value::Array(array) = value {
                    return match array.get(*index) {
                        Some(v) => Cow::Borrowed(v),
                        None => Cow::Owned(serde_json::Value::Null),
                    };
                }
            }
            GetJsonObjectMatcher::SubscriptAll => {
                if let serde_json::Value::Array(_) = value {
                    return Cow::Borrowed(value);
                }
            }
        }
        Cow::Owned(serde_json::Value::Null)
    }

    fn evaluate_sonic<'a>(&self, value: &'a sonic_rs::Value) -> Cow<'a, sonic_rs::Value> {
        match self {
            GetJsonObjectMatcher::Child(child) => {
                if let Some(object) = value.as_object() {
                    return match object.get(child) {
                        Some(child) => Cow::Borrowed(child),
                        None => Cow::Owned(sonic_rs::Value::default()),
                    };
                } else if let Some(array) = value.as_array() {
                    let vs = array
                        .into_iter()
                        .map(|item| {
                            if let Some(object) = item.as_object() {
                                match object.get(child) {
                                    Some(v) => v.clone(),
                                    None => sonic_rs::Value::default(),
                                }
                            } else {
                                sonic_rs::Value::default()
                            }
                        })
                        .filter(|r| !r.is_null())
                        .flat_map(|r| {
                            // keep consistent with hive UDFJson
                            let iter: Box<dyn Iterator<Item = sonic_rs::Value>> = match r {
                                v if v.is_array() => Box::new(
                                    v.into_array().expect("expected array value").into_iter(),
                                ),
                                other => Box::new(std::iter::once(other)),
                            };
                            iter
                        })
                        .collect::<Vec<_>>();

                    if vs.is_empty() {
                        return Cow::Owned(sonic_rs::Value::default());
                    }
                    return Cow::Owned(sonic_rs::Value::from(vs));
                }
            }
            GetJsonObjectMatcher::Subscript(index) => {
                if let Some(array) = value.as_array() {
                    return match array.get(*index) {
                        Some(v) => Cow::Borrowed(v),
                        None => Cow::Owned(sonic_rs::Value::default()),
                    };
                }
            }
            GetJsonObjectMatcher::SubscriptAll => {
                if let Some(_array) = value.as_array() {
                    return Cow::Borrowed(value);
                }
            }
        }
        Cow::Owned(sonic_rs::Value::default())
    }
}

#[cfg(test)]
mod test {
    use std::{error::Error, sync::Arc};

    use arrow::array::{AsArray, StringArray};
    use datafusion::{common::ScalarValue, logical_expr::ColumnarValue};

    use crate::spark_get_json_object::{
        GetJsonObjectEvaluator, JsonDialect, hive_get_parsed_json_object, spark_get_json_object,
        spark_get_parsed_json_object, spark_parse_json,
    };

    #[test]
    fn json_scalar_batch_cardinality() -> datafusion::common::Result<()> {
        use arrow::{
            datatypes::{DataType, Field, Schema},
            record_batch::RecordBatch,
        };
        use datafusion::{
            common::config::ConfigOptions,
            logical_expr::{ScalarUDF, Volatility},
            physical_expr::{
                PhysicalExpr, ScalarFunctionExpr,
                expressions::{Column, Literal},
            },
            prelude::create_udf,
        };
        use datafusion_ext_commons::{downcast_any, uda::UserDefinedArray};

        let schema = Arc::new(Schema::new(vec![Field::new("json", DataType::Utf8, true)]));
        let parse_udf = Arc::new(ScalarUDF::from(super::SparkParseJson::default()));
        let extract_udf = Arc::new(create_udf(
            "spark_ext_function_Spark_GetParsedJsonObject",
            vec![DataType::Binary, DataType::Utf8],
            DataType::Utf8,
            Volatility::Volatile,
            crate::create_auron_ext_function("Spark_GetParsedJsonObject", 0)?,
        ));
        let function = |udf: Arc<ScalarUDF>,
                        args: Vec<Arc<dyn PhysicalExpr>>,
                        result_type: DataType|
         -> Arc<dyn PhysicalExpr> {
            Arc::new(ScalarFunctionExpr::new(
                udf.name(),
                udf.clone(),
                args,
                Arc::new(Field::new("result", result_type, true)),
                Arc::new(ConfigOptions::default()),
            ))
        };
        for scalar in [true, false] {
            for value in [None, Some(r#"{"name":"Alice"}"#)] {
                for rows in [0, 1, 2, 8] {
                    let batch = RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(StringArray::from(vec![value; rows]))],
                    )?;
                    let input: Arc<dyn PhysicalExpr> = if scalar {
                        Arc::new(Literal::new(ScalarValue::Utf8(value.map(str::to_owned))))
                    } else {
                        Arc::new(Column::new("json", 0))
                    };
                    let parsed = function(parse_udf.clone(), vec![input], DataType::Binary);
                    let array = parsed.evaluate(&batch)?.into_array(rows)?;
                    assert_eq!(array.len(), rows);
                    if scalar && value.is_some() && rows > 1 {
                        let json = downcast_any!(array, UserDefinedArray)?;
                        let mut values = json.iter().flatten();
                        let first = values.next().expect("parsed JSON must be non-NULL");
                        assert!(values.all(|value| Arc::ptr_eq(first, value)));
                    }
                    let path = Arc::new(Literal::new(ScalarValue::from("$.name")));
                    let extract = function(extract_udf.clone(), vec![parsed, path], DataType::Utf8);
                    let result = extract.evaluate(&batch)?.into_array(rows)?;
                    assert_eq!(
                        result.as_string::<i32>().iter().collect::<Vec<_>>(),
                        vec![value.map(|_| "Alice"); rows]
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn spark_json_paths() -> Result<(), Box<dyn Error>> {
        let input = r#"[{"a":[1,2],"b":"one"},{"a":[3],"\u000ba":2},{"a":null},null]"#;
        let json = ColumnarValue::Scalar(ScalarValue::from(input));
        let parsed = spark_parse_json(std::slice::from_ref(&json))?;
        for (path, expected) in [
            ("$", Some(input)),
            ("[0]", None),
            ("$$", None),
            ("$[0", None),
            ("$[2].a", None),
            ("$[1].\u{000B}a", Some("[3]")),
            ("$[3]", Some("null")),
            ("$.a", None),
            ("$[*].a", Some("[[1,2],[3]]")),
            ("$[*].a[0]", Some("[1,3]")),
            ("$[*][*].a", Some("[1,2,3]")),
            ("$[1].a[*]", Some("3")),
            ("$[*].b", Some(r#""one""#)),
            ("$[*].missing", None),
            ("$[0]['b']", Some("one")),
            ("$[0] ['b']", Some("one")),
            ("$ [0].b", None),
            ("$.[0].b", None),
            ("$[].b", None),
        ] {
            let arg = ColumnarValue::Scalar(ScalarValue::from(path));
            let direct = spark_get_json_object(&[json.clone(), arg.clone()])?.into_array(1)?;
            let cached = spark_get_parsed_json_object(&[parsed.clone(), arg])?.into_array(1)?;
            let actual = direct.as_string::<i32>().iter().next();
            assert_eq!(actual, Some(expected), "{path}");
            assert_eq!(&cached, &direct, "{path}");
        }
        Ok(())
    }

    #[test]
    fn spark_duplicate_keys() -> datafusion::common::Result<()> {
        let path = "$.a.ts";
        let projection = super::JsonProjection::from_paths(vec![
            (path, JsonDialect::Spark),
            (path, JsonDialect::Hive),
        ])
        .expect("both paths should support projection");
        let padded = format!(r#"{{"a":{{}},"a":{{"ts":2}}}}{}"#, " ".repeat(300));
        let json = ColumnarValue::Array(Arc::new(StringArray::from(vec![
            r#"{"a":[{"ts":1}],"a":{"ts":[1]}}"#,
            &padded,
            r#"{"a":{"ts":3},"a":{"ts":4}}"#,
        ])));
        let parsed = super::parse_json(&[json], Some(&projection))?;
        let path = ColumnarValue::Scalar(ScalarValue::from(path));
        let spark = spark_get_parsed_json_object(&[parsed.clone(), path.clone()])?.into_array(3)?;
        let hive = hive_get_parsed_json_object(&[parsed, path])?.into_array(3)?;
        assert_eq!(spark.as_ref(), &StringArray::from(vec!["[1]", "2", "3"]));
        assert_eq!(
            hive.as_ref(),
            &StringArray::from(vec![Some("[1]"), None, Some("3")])
        );
        Ok(())
    }

    #[test]
    fn spark_nested_wildcards() -> Result<(), Box<dyn Error>> {
        for (input, path, expected) in [
            (r#"{"a":[],"a":[1]}"#, "$.a[*][*]", "[] [1]"),
            (r#"[[{"a":[]}],[{"a":[1]}]]"#, "$[*][*][*].a[*][*]", "[[1]]"),
            (
                r#"[{"a":[]},{"a":[1]},{"a":[2]}]"#,
                "$[*].a[*][*]",
                "[[],[1],[2]]",
            ),
        ] {
            let json = ColumnarValue::Scalar(ScalarValue::from(input));
            let path = ColumnarValue::Scalar(ScalarValue::from(path));
            let parsed = spark_parse_json(&[json])?;
            let result = spark_get_parsed_json_object(&[parsed, path])?.into_array(1)?;
            assert_eq!(result.as_ref(), &StringArray::from(vec![expected]));
        }
        Ok(())
    }

    #[test]
    fn test_json_scalar_input() -> Result<(), Box<dyn Error>> {
        let path = ColumnarValue::Scalar(ScalarValue::from("$.status"));
        for (input, expected) in [
            (Some(r#"{"status":"success"}"#), Some("success")),
            (Some("invalid json"), None),
            (Some(""), None),
            (None, None),
        ] {
            let input = ColumnarValue::Scalar(ScalarValue::Utf8(input.map(str::to_owned)));
            let output = spark_get_json_object(&[input.clone(), path.clone()])?.into_array(1)?;
            assert_eq!(output.len(), 1);
            assert_eq!(output.as_string::<i32>().iter().next(), Some(expected));

            let parsed = spark_parse_json(&[input])?;
            assert!(matches!(&parsed, ColumnarValue::Array(array) if array.len() == 1));
            let output = spark_get_parsed_json_object(&[parsed, path.clone()])?.into_array(1)?;
            assert_eq!(output.len(), 1);
            assert_eq!(output.as_string::<i32>().iter().next(), Some(expected));
        }
        Ok(())
    }

    #[test]
    fn test_get_parsed_json_object_null_scalar() -> Result<(), Box<dyn Error>> {
        for input in [ScalarValue::Null, ScalarValue::Binary(None)] {
            let output = spark_get_parsed_json_object(&[
                ColumnarValue::Scalar(input),
                ColumnarValue::Scalar(ScalarValue::from("$.status")),
            ])?
            .into_array(1)?;
            assert_eq!(output.len(), 1);
            assert_eq!(output.as_string::<i32>().iter().next(), Some(None));
        }
        Ok(())
    }

    #[test]
    fn test_hive_demo() -> Result<(), Box<dyn Error>> {
        let input = r#"
            {
                "store": {
                    "fruit": [
                        {
                            "weight": 8,
                            "type": "apple"
                        },
                        {
                            "weight": 9,
                            "type": "pear"
                        }
                    ],
                    "bicycle": {
                        "price": 19.95,
                        "color": "red"
                    }
                },
                "email": "amy@only_for_json_udf_test.net",
                "owner": "amy"
            }"#;

        let path = "$.owner";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("amy".to_owned())
        );

        let path = "$.  owner";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("amy".to_owned())
        );

        let path = "$.store.bicycle.price";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("19.95".to_owned())
        );

        let path = "$.  store.  bicycle.  price";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("19.95".to_owned())
        );

        let path = "$.store.fruit[0]";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some(r#"{"weight":8,"type":"apple"}"#.to_owned())
        );

        let path = "$. store.  fruit[0]";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some(r#"{"weight":8,"type":"apple"}"#.to_owned())
        );

        let path = "$.store.fruit[1].weight";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("9".to_owned())
        );

        let path = "$.store.fruit[*]";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some(r#"[{"weight":8,"type":"apple"},{"weight":9,"type":"pear"}]"#.to_owned())
        );

        let path = "$. store.  fruit[*]";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some(r#"[{"weight":8,"type":"apple"},{"weight":9,"type":"pear"}]"#.to_owned())
        );

        let path = "$.store.fruit.[1].type";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("pear".to_owned())
        );

        let path = "$. store.  fruit.  [1]. type";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            Some("pear".to_owned())
        );

        let path = "$.non_exist_key";
        assert_eq!(
            GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)
                .expect("failed to create evaluator")
                .evaluate(input)
                .expect("evaluation failed"),
            None
        );
        Ok(())
    }

    #[test]
    fn test_2() -> Result<(), Box<dyn Error>> {
        let input = r#"
            {
                "ID": 121,
                "message": {
                    "name": "
                        非法换行
                        非法转义\哈
                        特殊字符😍
                        Asher
                    ",
                    "location": [
                        {
                            "county": "浦东",
                            "city": "1.234"
                        },
                        {
                            "county": "西直门",
                            "city": 1.234
                        },
                        {
                            "other": "invalid"
                        }
                    ]
                }
            }"#;
        let input_array = Arc::new(StringArray::from(vec![input]));
        let parsed = spark_parse_json(&[ColumnarValue::Array(input_array)])?;

        let path = ColumnarValue::Scalar(ScalarValue::from("$.message.location.county"));
        let r = spark_get_parsed_json_object(&[parsed.clone(), path.clone()])?.into_array(1)?;
        assert_eq!(r.as_string::<i32>().iter().next(), Some(None));
        let r = hive_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element");
        assert_eq!(v, Some(r#"["浦东","西直门"]"#));

        let path = ColumnarValue::Scalar(ScalarValue::from("$.message.location.NOT_EXISTED"));
        let r = spark_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element");
        assert_eq!(v, None);

        let path = ColumnarValue::Scalar(ScalarValue::from("$.message.name"));
        let r = spark_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element")
            .ok_or("value is NULL")?;
        assert!(v.contains("Asher"));

        let path = ColumnarValue::Scalar(ScalarValue::from("$.message.location.city"));
        let r = hive_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element");
        assert_eq!(v, Some(r#"["1.234",1.234]"#));

        let path = ColumnarValue::Scalar(ScalarValue::from("$.message.location[0]"));
        let r = spark_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element");
        assert_eq!(v, Some(r#"{"city":"1.234","county":"浦东"}"#));

        let path = ColumnarValue::Scalar(ScalarValue::from("$.message.location[].county"));
        let r = hive_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element");
        assert_eq!(v, Some(r#"["浦东","西直门"]"#));
        Ok(())
    }

    #[test]
    fn test_3() -> Result<(), Box<dyn Error>> {
        let input = r#"
            {
                "i1": [
                    {
                        "j1": 100,
                        "j2": [
                            200,
                            300
                        ]
                    }, {
                        "j1": 300,
                        "j2": [
                            400,
                            500
                        ]
                    }, {
                        "j1": 300,
                        "j2": null
                    }, {
                        "j1": 300,
                        "j2": "other"
                    }
                ]
            }
        "#;
        let input_array = Arc::new(StringArray::from(vec![input]));
        let parsed = spark_parse_json(&[ColumnarValue::Array(input_array)])?;

        let path = ColumnarValue::Scalar(ScalarValue::from("$.i1.j2"));
        let r = hive_get_parsed_json_object(&[parsed.clone(), path])?.into_array(1)?;
        let v = r
            .as_string::<i32>()
            .iter()
            .next()
            .expect("missing first element");

        // NOTE:
        // standard jsonpath should output [[200,300],[400, 500],null,"other"]
        // but we have to keep consistent with hive UDFJson
        assert_eq!(v, Some(r#"[200,300,400,500,"other"]"#));
        Ok(())
    }
}
