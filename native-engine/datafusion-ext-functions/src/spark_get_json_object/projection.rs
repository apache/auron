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
    borrow::Cow,
    hash::{Hash, Hasher},
    ops::Range,
    sync::Arc,
};

use arrow::array::StringArray;
use sonic_rs::{PointerNode, PointerTree, get_many_strict_with_status};

use super::{
    GetJsonObjectError, GetJsonObjectEvaluator, GetJsonObjectMatcher, JsonDialect,
    sonic_value_to_string,
};

#[derive(Debug)]
pub(super) struct JsonProjection {
    // The tree assigns its result slots in insertion order.
    paths: Arc<[(String, JsonDialect)]>,
    tree: PointerTree,
}

impl PartialEq for JsonProjection {
    fn eq(&self, other: &Self) -> bool {
        self.paths == other.paths
    }
}

impl Eq for JsonProjection {}

impl Hash for JsonProjection {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.paths.hash(state)
    }
}

impl JsonProjection {
    pub(super) fn from_paths(mut paths: Vec<(&str, JsonDialect)>) -> Option<Self> {
        if paths.is_empty() {
            return None;
        }
        paths.sort_unstable();
        paths.dedup();

        let mut tree = PointerTree::new();
        for &(path, dialect) in &paths {
            let matchers = GetJsonObjectEvaluator::try_new(path, dialect)
                .ok()?
                .matchers;
            // The strict scanner traverses at most 32 containers along a matched path.
            if matchers.is_empty() || matchers.len() > 32 {
                return None;
            }
            let nodes = matchers
                .iter()
                .map(|matcher| match matcher {
                    GetJsonObjectMatcher::Child(key) => Some(PointerNode::from(key.as_str())),
                    GetJsonObjectMatcher::Subscript(index) => Some(PointerNode::from(index)),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            if !tree.try_add_path(&nodes) {
                return None;
            }
        }
        Some(Self {
            paths: paths.into_iter().map(|(p, d)| (p.to_owned(), d)).collect(),
            tree,
        })
    }

    fn parse(&self, source: &Arc<StringArray>, row: usize) -> Option<(ProjectedJson, bool)> {
        let input = source.value(row);
        let mut materialized_bytes = 0usize;
        // Track selected input bytes that require copying or normalization. If
        // they dominate the document, building one reusable DOM may be cheaper.
        let (values, has_dup) = get_many_strict_with_status(input, &self.tree, |range, decoded| {
            let raw = &input.as_bytes()[range.clone()];
            if let Some(text) = decoded {
                materialized_bytes = materialized_bytes.saturating_add(raw.len());
                return ProjectedValue::DecodedString(text.into());
            }
            if raw[0] == b'[' && is_compact_integer_array(raw) {
                return ProjectedValue::VerbatimArray(range);
            }
            if matches!(raw[0], b'{' | b'[') {
                // Overlapping parent and child spans are rendered by separate getters.
                materialized_bytes = materialized_bytes.saturating_add(raw.len());
            }
            ProjectedValue::Raw(range)
        })
        .ok()?;
        // The scanner keeps the first key, but Spark may match a later occurrence.
        if has_dup && self.paths.iter().any(|(_, d)| *d == JsonDialect::Spark) {
            return None;
        }
        Some((
            ProjectedJson {
                paths: self.paths.clone(),
                source: source.clone(),
                row,
                values,
            },
            materialized_bytes >= input.len().div_ceil(2),
        ))
    }
}

// Learn from eligible rows in this batch only. One unusual row does not turn
// projection off. After repeated expensive lookups, periodically probe again so
// a change in input shape can bring back the sparse fast path.
pub(super) struct BatchProjection<'a> {
    projection: Option<&'a JsonProjection>,
    next_eager_window: u8,
    eager_rows_left: u8,
}

impl<'a> BatchProjection<'a> {
    pub(super) fn new(projection: Option<&'a JsonProjection>) -> Self {
        Self {
            projection,
            next_eager_window: 0,
            eager_rows_left: 0,
        }
    }

    pub(super) fn parse(&mut self, source: &Arc<StringArray>, row: usize) -> Option<ProjectedJson> {
        let projection = self.projection?;
        // On short documents a full parse is cheaper than setting up path matches.
        if source.value(row).len() < 256 {
            return None;
        }
        if self.eager_rows_left > 0 {
            self.eager_rows_left -= 1;
            return None;
        }

        let (projected, expensive) = match projection.parse(source, row) {
            Some((value, dense)) => (Some(value), dense),
            None => (None, true),
        };
        if expensive {
            // Try again immediately after one miss. Consecutive misses lead to
            // 1, 3, 7, ... eager rows, with a fresh probe at least every 64 rows.
            self.eager_rows_left = self.next_eager_window;
            self.next_eager_window = (self.next_eager_window * 2 + 1).min(63);
        } else {
            self.next_eager_window = 0;
        }
        projected
    }
}

#[derive(Debug)]
pub(super) struct ProjectedJson {
    paths: Arc<[(String, JsonDialect)]>,
    source: Arc<StringArray>,
    row: usize,
    values: Vec<Option<ProjectedValue>>,
}

#[derive(Debug)]
enum ProjectedValue {
    Raw(Range<usize>),
    VerbatimArray(Range<usize>),
    DecodedString(Box<str>),
}

impl ProjectedJson {
    pub(super) fn source(&self) -> &str {
        self.source.value(self.row)
    }

    pub(super) fn lookup(
        &self,
        key: (&str, JsonDialect),
        keep_null: bool,
    ) -> Result<Option<Cow<'_, str>>, GetJsonObjectError> {
        let slot = self
            .paths
            .binary_search_by(|(path, dialect)| (path.as_str(), *dialect).cmp(&key))
            .map_err(|_| GetJsonObjectError::InvalidJsonPath)?;
        match &self.values[slot] {
            Some(ProjectedValue::Raw(range)) => render(&self.source()[range.clone()], keep_null),
            Some(ProjectedValue::VerbatimArray(range)) => {
                Ok(Some(Cow::Borrowed(&self.source()[range.clone()])))
            }
            Some(ProjectedValue::DecodedString(text)) => Ok(Some(Cow::Borrowed(text))),
            None => Ok(None),
        }
    }
}

// The complete input is already validated. Borrow values in their SQL output
// form, and deserialize remaining complex values only when the path is read.
fn render(raw: &str, keep_null: bool) -> Result<Option<Cow<'_, str>>, GetJsonObjectError> {
    match raw.as_bytes() {
        b"null" => Ok(keep_null.then_some(Cow::Borrowed(raw))),
        b"true" | b"false" => Ok(Some(Cow::Borrowed(raw))),
        [b'"', .., b'"'] => Ok(Some(Cow::Borrowed(&raw[1..raw.len() - 1]))),
        digits if digits.len() <= 18 && digits.iter().all(u8::is_ascii_digit) => {
            Ok(Some(Cow::Borrowed(raw)))
        }
        _ => {
            let value = sonic_rs::from_str(raw).map_err(|_| GetJsonObjectError::InvalidInput)?;
            Ok(sonic_value_to_string(&value)?.map(Cow::Owned))
        }
    }
}

// The strict scan already validated the grammar. Compact arrays of small exact
// integers are already in SQL output form, including nested arrays. Sonic
// normalizes negative zero, so leave it and all other number formats to render.
fn is_compact_integer_array(raw: &[u8]) -> bool {
    raw.split(|c| matches!(c, b'[' | b']' | b',')).all(|token| {
        let digits = token.strip_prefix(b"-").unwrap_or(token);
        token != b"-0" && digits.len() <= 18 && digits.iter().all(u8::is_ascii_digit)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spark_get_json_object::ParsedJsonValue;
    use JsonDialect::{Hive, Spark};

    type TestResult = Result<(), GetJsonObjectError>;

    fn direct_projection(paths: &[&str]) -> JsonProjection {
        JsonProjection::from_paths(paths.iter().map(|&p| (p, Hive)).collect())
            .expect("direct test paths should support projection")
    }

    fn parse(projection: &JsonProjection, json: &str) -> Option<ProjectedJson> {
        projection
            .parse(&Arc::new(StringArray::from(vec![json])), 0)
            .map(|(value, _)| value)
    }

    fn parse_row(
        json: &str,
        projection: Option<&JsonProjection>,
        fallback_enabled: bool,
    ) -> Option<ParsedJsonValue> {
        super::super::parse_json_row(
            &Arc::new(StringArray::from(vec![json])),
            0,
            &mut BatchProjection::new(projection),
            fallback_enabled,
        )
    }

    #[test]
    fn only_specializes_direct_compatible_paths() {
        for paths in [
            vec![],
            vec!["$"],
            vec!["$.items[*].id"],
            vec!["$.a", "bad"],
            vec!["$[0]", "$.a"],
            vec!["$.a[0]", "$.a.b"],
        ] {
            let projection = JsonProjection::from_paths(paths.iter().map(|&p| (p, Hive)).collect());
            assert!(projection.is_none(), "{paths:?}");
        }
        assert_eq!(
            direct_projection(&["$.a.b", "$.a", "$.a.b"]),
            direct_projection(&["$.a", "$.a.b"])
        );
    }

    #[test]
    fn same_path_can_select_different_fields_by_dialect() -> TestResult {
        let spark = ("$.\ta", Spark);
        let hive = ("$.\ta", Hive);
        let projection = JsonProjection::from_paths(vec![hive, spark])
            .expect("both paths should support projection");
        let row =
            parse(&projection, r#"{"a":1,"\ta":2}"#).expect("both fields should be projected");
        assert_eq!(row.lookup(spark, false)?.as_deref(), Some("1"));
        assert_eq!(row.lookup(hive, false)?.as_deref(), Some("2"));
        Ok(())
    }

    #[test]
    fn selected_ranges_share_input_and_borrow_the_original_row() -> TestResult {
        let projection = direct_projection(&["$.id", "$.text", "$.rest"]);
        let (first, second) = {
            let input = Arc::new(StringArray::from(vec![
                r#"{"id":42,"text":"first","rest":[1, 2]}"#,
                r#"{"text":"second","rest":[3, 4],"id":91}"#,
            ]));
            let (first, _) = projection
                .parse(&input, 0)
                .expect("first row should support projection");
            let (second, _) = projection
                .parse(&input, 1)
                .expect("second row should support projection");
            assert!(Arc::ptr_eq(&first.source, &second.source));
            (first, second)
        };
        assert!(matches!(
            second.lookup(("$.id", Hive), false)?,
            Some(Cow::Borrowed("91"))
        ));
        let text = first
            .lookup(("$.text", Hive), false)?
            .expect("first row contains text");
        assert!(
            matches!(text, Cow::Borrowed(_)),
            "unescaped string must borrow the input"
        );
        let start = first
            .source()
            .find("first")
            .expect("first row contains the unescaped text");
        assert_eq!(text.as_ptr(), first.source()[start..].as_ptr());
        assert_eq!(
            second.lookup(("$.rest", Hive), false)?.as_deref(),
            Some("[3,4]")
        );
        Ok(())
    }

    #[test]
    fn selected_values_match_eager_formatting() -> TestResult {
        let paths = [
            "$.a",
            "$.a.b",
            "$.a.missing",
            "$.a.s",
            "$.items[1]",
            "$.items[2]",
            "$.items[9]",
            "$.n",
            "$.bool",
            "$.wide",
            "$.obj",
            "$.negative",
        ];
        let projection = direct_projection(&paths);
        let json = r#"{"a":{"b":1.00,"b":2,"s":"test\n\u0041"},"a":{"b":7},"items":[0, null, 9],
                          "n":1e-2,"negative":-0,"bool":true,"wide":18446744073709551616,
                          "obj":[{"x": 1, "x":2}]}"#;
        let selected =
            parse(&projection, json).expect("object with duplicate keys should support projection");
        let full = sonic_rs::from_str(json).expect("fixture should be valid JSON");
        for path in paths {
            let expected = GetJsonObjectEvaluator::try_new(path, JsonDialect::Hive)?
                .evaluate_with_value_sonic(&full)?;
            assert_eq!(
                selected.lookup((path, Hive), false)?.as_deref(),
                expected.as_deref(),
                "{path}"
            );
        }
        let projection = direct_projection(&["$.a.b"]);
        let escaped = parse(&projection, r#"{"\u0061":{"\u0062":"value"}}"#)
            .expect("escaped field names should support projection");
        assert_eq!(
            escaped.lookup(("$.a.b", Hive), false)?.as_deref(),
            Some("value")
        );
        Ok(())
    }

    #[test]
    fn compact_arrays_and_escaped_strings_reuse_the_validated_value() -> TestResult {
        let projection = direct_projection(&["$.x"]);
        for (raw, borrowed) in [
            ("[]", true),
            ("[1,[2,-3],[],0]", true),
            ("[999999999999999999]", true),
            ("[-0]", false),
            ("[1, 2]", false),
            ("[1.00,1e2]", false),
            ("[18446744073709551616]", false),
            (r#"["123"]"#, false),
            (r#"[{"k":123}]"#, false),
            (r#""a\n\uD83D\uDE03""#, true),
        ] {
            let input = format!(r#"{{"x":{raw}}}"#);
            let projected = parse(&projection, &input)
                .expect("object with an x field should support projection");
            let actual = projected
                .lookup(("$.x", Hive), false)?
                .expect("fixture has a non-null x field");
            let full: sonic_rs::Value =
                sonic_rs::from_str(raw).expect("fixture should be valid JSON");
            assert_eq!(
                Some(actual.as_ref()),
                sonic_value_to_string(&full)?.as_deref(),
                "{raw}"
            );
            assert_eq!(matches!(actual, Cow::Borrowed(_)), borrowed, "{raw}");
        }
        Ok(())
    }

    #[test]
    fn scalar_rendering_matches_sonic_for_root_array_indices() -> TestResult {
        let projection = JsonProjection::from_paths(vec![("$[0]", Spark), ("$[0]", Hive)])
            .expect("root array indices should support projection");
        for raw in [
            "null",
            "false",
            "0",
            "-42",
            "123456789012345678",
            "-0.0",
            "1e+10",
            "18446744073709551615",
            r#""""#,
            r#""中文""#,
            r#""\uD83D\uDE03\\\"""#,
        ] {
            let input = format!("[{raw}]");
            let value = sonic_rs::from_str(&input).expect("fixture should be valid JSON");
            let expected = GetJsonObjectEvaluator::try_new("$[0]", JsonDialect::Hive)?
                .evaluate_with_value_sonic(&value)?;
            let projected =
                parse(&projection, &input).expect("root array should support projection");
            if raw == "null" {
                assert_eq!(
                    projected.lookup(("$[0]", Spark), true)?.as_deref(),
                    Some("null")
                );
            }
            assert_eq!(
                projected.lookup(("$[0]", Hive), false)?.as_deref(),
                expected.as_deref(),
                "{raw}"
            );
        }
        Ok(())
    }

    #[test]
    fn skips_selective_parsing_for_short_rows_and_implicit_array_lookups()
    -> Result<(), &'static str> {
        let projection = direct_projection(&["$.a.b"]);
        assert!(matches!(
            parse_row(r#"{"a":{"b":1}}"#, Some(&projection), false),
            Some(ParsedJsonValue::Sonic(_))
        ));
        let noise = "x".repeat(512);
        let object = format!(r#"{{"a":{{"b":"ok"}},"noise":"{noise}"}}"#);
        assert!(matches!(
            parse_row(&object, Some(&projection), false),
            Some(ParsedJsonValue::Projected(_))
        ));
        let array = format!(r#"{{"a":[{{"b":1}},{{"b":2}}],"noise":"{noise}"}}"#);
        let Some(ParsedJsonValue::Sonic(value)) = parse_row(&array, Some(&projection), false)
        else {
            return Err("expected the eager parser for an implicit array lookup");
        };
        assert_eq!(
            GetJsonObjectEvaluator::try_new("$.a.b", JsonDialect::Hive)
                .map_err(|_| "invalid test path")?
                .evaluate_with_value_sonic(&value)
                .map_err(|_| "eager evaluation of $.a.b failed")?
                .as_deref(),
            Some("[1,2]")
        );
        Ok(())
    }

    #[test]
    fn keeps_shallow_fields_projected_when_a_sibling_is_deep() -> Result<(), &'static str> {
        let projection = direct_projection(&["$.user.id.a", "$.user.id.b"]);
        let history = "x".repeat(256);
        let deep = format!("{}0{}", "[".repeat(40), "]".repeat(40));
        let json =
            format!(r#"{{"user":{{"id":{{"a":1,"b":2}}}},"history":"{history}","deep":{deep}}}"#);
        let Some(ParsedJsonValue::Projected(value)) = parse_row(&json, Some(&projection), false)
        else {
            return Err("expected a selective scan despite the depth of the unrequested sibling");
        };
        for (path, expected) in [("$.user.id.a", "1"), ("$.user.id.b", "2")] {
            assert_eq!(
                value
                    .lookup((path, Hive), false)
                    .map_err(|_| "shallow field lookup failed")?
                    .as_deref(),
                Some(expected),
                "{path}"
            );
        }
        Ok(())
    }

    #[test]
    fn batch_projection_recovers_when_the_input_shape_changes() -> TestResult {
        let projection = direct_projection(&["$.x"]);
        let mut batch = BatchProjection::new(Some(&projection));
        let large = "1,".repeat(256);
        let dense = format!(r#"{{"x":{{"items":[{large}0]}}}}"#);
        let sparse = format!(r#"{{"x":17,"other":[{large}0]}}"#);
        let invalid = format!("{sparse} trailing");
        let source = Arc::new(StringArray::from(vec![
            invalid.as_str(),
            sparse.as_str(),
            dense.as_str(),
        ]));
        assert!(batch.parse(&source, 0).is_none());
        assert!(batch.parse(&source, 1).is_some());
        assert!(batch.parse(&source, 2).is_some());
        assert!(batch.parse(&source, 2).is_some());
        assert!(batch.parse(&source, 1).is_none());
        assert!(batch.parse(&source, 1).is_some());
        for _ in 0..256 {
            batch.parse(&source, 2);
        }
        let recovered = (0..64)
            .find_map(|_| batch.parse(&source, 1))
            .expect("a sparse row should restore projection within 64 rows");
        assert_eq!(
            recovered.lookup(("$.x", Hive), false)?.as_deref(),
            Some("17")
        );
        Ok(())
    }

    #[test]
    fn validates_skipped_content_preserving_parser_fallback() {
        let projection = direct_projection(&["$.x"]);
        let padding = " ".repeat(256);
        for bad in [
            r#"{"x":1} trailing"#,
            r#"{"x":1,"bad":[3,]}"#,
            r#"{"x":null,"bad":{"text":"\uD800"}}"#,
            r#"{"x":1,"bad":"\uQQQQ"}"#,
            r#"{"x":1,"bad":1e9999}"#,
            r#"{"x":1,"x":[1,]}"#,
        ] {
            let json = format!("{padding}{bad}");
            assert!(parse(&projection, &json).is_none(), "{bad}");
            for fallback in [false, true] {
                let old = parse_row(&json, None, fallback);
                let new = parse_row(&json, Some(&projection), fallback);
                assert_eq!(
                    old.as_ref().map(std::mem::discriminant),
                    new.as_ref().map(std::mem::discriminant),
                    "{bad}"
                );
            }
        }
    }
}
