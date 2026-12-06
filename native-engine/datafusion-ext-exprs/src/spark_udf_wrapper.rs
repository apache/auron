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
    collections::HashMap,
    fmt::{Debug, Display, Formatter},
    hash::{Hash, Hasher},
    sync::Arc,
};

use arrow::{
    array::{Array, ArrayRef, StructArray, as_struct_array, make_array, new_empty_array},
    datatypes::{DataType, Field, Fields, Schema, SchemaRef},
    ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use auron_jni_bridge::{
    is_task_running,
    jni_bridge::{JavaClasses, LocalRef, THREAD_JNIENV},
    jni_call, jni_call_static, jni_map_error_with_env, jni_new_direct_byte_buffer,
    jni_new_global_ref, jvalues,
};
use datafusion::{
    error::Result,
    logical_expr::ColumnarValue,
    physical_expr::{PhysicalExprRef, physical_exprs_equal},
    physical_expr_common::physical_expr::DynEq,
    physical_plan::PhysicalExpr,
};
use datafusion_ext_commons::{
    arrow::{cast::cast, ffi::export_ffi_array},
    df_execution_err,
};
use jni::objects::{GlobalRef, JObject};
use once_cell::sync::OnceCell;

#[derive(Clone, PartialEq, Eq, Hash)]
enum Callback {
    Scalar(Arc<Vec<u8>>),
    Fused {
        members: Arc<[FusedMember]>,
        use_subexpression_elimination: bool,
    },
}

#[derive(PartialEq, Eq, Hash)]
struct FusedMember {
    serialized: Arc<Vec<u8>>,
    input_ordinals: Vec<i32>,
}

pub struct SparkUDFWrapperExpr {
    callback: Callback,
    fusion_options: Option<(u32, bool)>,
    pub return_type: DataType,
    pub return_nullable: bool,
    pub params: Vec<PhysicalExprRef>,
    pub import_schema: SchemaRef,
    pub params_schema: OnceCell<SchemaRef>,
    jcontext: OnceCell<GlobalRef>,
    expr_string: String,
}

impl PartialEq for SparkUDFWrapperExpr {
    fn eq(&self, other: &Self) -> bool {
        physical_exprs_equal(&self.params, &other.params)
            && self.callback == other.callback
            && self.fusion_options == other.fusion_options
            && self.return_type == other.return_type
            && self.return_nullable == other.return_nullable
    }
}

impl Eq for SparkUDFWrapperExpr {}

impl SparkUDFWrapperExpr {
    pub fn try_new(
        serialized: Vec<u8>,
        return_type: DataType,
        return_nullable: bool,
        params: Vec<PhysicalExprRef>,
        expr_string: String,
    ) -> Result<Self> {
        Ok(Self {
            callback: Callback::Scalar(serialized.into()),
            fusion_options: None,
            return_type: return_type.clone(),
            return_nullable,
            params,
            import_schema: Arc::new(Schema::new(vec![Field::new("", return_type, true)])),
            params_schema: OnceCell::new(),
            jcontext: OnceCell::new(),
            expr_string,
        })
    }

    pub fn with_fusion_options(
        mut self,
        max_fields: u32,
        use_subexpression_elimination: bool,
    ) -> Self {
        self.fusion_options = (max_fields > 0 && matches!(self.callback, Callback::Scalar(_)))
            .then_some((max_fields, use_subexpression_elimination));
        self
    }

    pub fn fusion_options(&self) -> Option<(u32, bool)> {
        self.fusion_options
    }

    pub fn fuse(wrappers: &[&Self]) -> Option<PhysicalExprRef> {
        let options = wrappers.first()?.fusion_options?;
        let (max_fields, use_subexpression_elimination) = options;
        // JNI represents both array lengths and indices with signed 32-bit integers.
        let field_budget = max_fields.min(i32::MAX as u32) as usize;
        if wrappers.len() < 2 || wrappers.len() > field_budget {
            return None;
        }

        let mut params = Vec::new();
        let mut param_indices = HashMap::new();
        let mut members = Vec::with_capacity(wrappers.len());
        let mut fields = Vec::with_capacity(wrappers.len());
        for (index, wrapper) in wrappers.iter().enumerate() {
            let Callback::Scalar(serialized) = &wrapper.callback else {
                return None;
            };
            if wrapper.fusion_options != Some(options) || wrapper.params.len() >= field_budget {
                return None;
            }
            let mut input_ordinals = Vec::with_capacity(wrapper.params.len());
            for param in &wrapper.params {
                let next = params.len();
                let ordinal = param_indices.entry(param).or_insert_with(|| {
                    params.push(param.clone());
                    next as i32
                });
                if params.len() > field_budget - wrappers.len() {
                    return None;
                }
                input_ordinals.push(*ordinal);
            }
            members.push(FusedMember {
                serialized: serialized.clone(),
                input_ordinals,
            });
            fields.push(Field::new(
                format!("col{}", index + 1),
                wrapper.return_type.clone(),
                wrapper.return_nullable,
            ));
        }
        let fields = Fields::from(fields);
        Some(Arc::new(Self {
            callback: Callback::Fused {
                members: members.into(),
                use_subexpression_elimination,
            },
            fusion_options: None,
            return_type: DataType::Struct(fields.clone()),
            return_nullable: false,
            params,
            import_schema: Arc::new(Schema::new(fields)),
            params_schema: OnceCell::new(),
            jcontext: OnceCell::new(),
            expr_string: format!(
                "GroupedFallback({})",
                wrappers
                    .iter()
                    .map(|w| w.expr_string.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }))
    }

    fn jcontext(&self) -> Result<GlobalRef> {
        self.jcontext
            .get_or_try_init(|| {
                let context = match &self.callback {
                    Callback::Scalar(serialized) => {
                        let serialized_buf = jni_new_direct_byte_buffer!(serialized)?;
                        jni_call_static!(JniBridge.getAuronUDFWrapperContext(serialized_buf.as_obj()) -> JObject)?
                    }
                    Callback::Fused { members, use_subexpression_elimination } => {
                        grouped_context(members, *use_subexpression_elimination)?
                    }
                };
                jni_new_global_ref!(context.as_obj())
            })
            .cloned()
    }
}

fn grouped_context(
    members: &[FusedMember],
    use_subexpression_elimination: bool,
) -> Result<LocalRef<'static>> {
    THREAD_JNIENV.with(|env| {
        let context = env.with_local_frame(16, || {
            let count = members.len() as i32;
            let expressions =
                env.new_object_array(count, "java/nio/ByteBuffer", JObject::null())?;
            let mappings = env.new_object_array(count, "[I", JObject::null())?;
            for (index, member) in members.iter().enumerate() {
                // Java deserializes synchronously. Each buffer borrows the corresponding Arc.
                let buffer = env.auto_local(unsafe {
                    env.new_direct_byte_buffer(
                        member.serialized.as_ptr() as *mut u8,
                        member.serialized.len(),
                    )?
                });
                let array = env.new_int_array(member.input_ordinals.len() as i32)?;
                let ordinals = env.auto_local(unsafe { JObject::from_raw(array) });
                env.set_int_array_region(array, 0, &member.input_ordinals)?;
                env.set_object_array_element(expressions, index as i32, buffer.as_obj())?;
                env.set_object_array_element(mappings, index as i32, ordinals.as_obj())?;
            }
            env.call_static_method(
                JavaClasses::get().cJniBridge.class,
                "getGroupedAuronUDFWrapperContext",
                "([Ljava/nio/ByteBuffer;[[IZ)Lorg/apache/auron/functions/AuronUDFWrapperContext;",
                jvalues!(
                    unsafe { JObject::from_raw(expressions) },
                    unsafe { JObject::from_raw(mappings) },
                    use_subexpression_elimination,
                ),
            )?
            .l()
        });
        jni_map_error_with_env!(env, context).map(LocalRef)
    })
}

impl Display for SparkUDFWrapperExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Debug::fmt(self, f)
    }
}

impl Debug for SparkUDFWrapperExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "UDFWrapper({})", self.expr_string)
    }
}

impl Hash for SparkUDFWrapperExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.params.hash(state);
        self.callback.hash(state);
        self.fusion_options.hash(state);
    }
}

impl PhysicalExpr for SparkUDFWrapperExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(self.return_type.clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(self.return_nullable)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        if !is_task_running() {
            df_execution_err!("SparkUDFWrapper: is_task_running=false")?;
        }

        let batch_schema = batch.schema();
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(ColumnarValue::Array(new_empty_array(&self.return_type)));
        }

        // init params schema
        let params_schema = self
            .params_schema
            .get_or_try_init(|| -> Result<SchemaRef> {
                let mut param_fields = Vec::with_capacity(self.params.len());
                for param in &self.params {
                    param_fields.push(Field::new(
                        "",
                        param.data_type(batch_schema.as_ref())?,
                        param.nullable(batch_schema.as_ref())?,
                    ));
                }
                Ok(Arc::new(Schema::new(param_fields)))
            })?;

        // evaluate params
        let params: Vec<ArrayRef> = self
            .params
            .iter()
            .zip(params_schema.fields())
            .map(|(param, field)| {
                let param_array = param.evaluate(batch).and_then(|r| r.into_array(num_rows))?;
                cast(&param_array, field.data_type())
            })
            .collect::<Result<_>>()?;
        let params_batch = RecordBatch::try_new_with_options(
            params_schema.clone(),
            params,
            &RecordBatchOptions::new().with_row_count(Some(num_rows)),
        )?;

        // invoke UDF through JNI
        Ok(ColumnarValue::Array(invoke_udf(
            self.jcontext()?,
            params_batch,
            self.import_schema.clone(),
            matches!(self.callback, Callback::Fused { .. }),
        )?))
    }

    fn children(&self) -> Vec<&PhysicalExprRef> {
        self.params.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<PhysicalExprRef>,
    ) -> Result<PhysicalExprRef> {
        if children.len() != self.params.len() {
            return df_execution_err!("fallback expression input arity changed during rebinding");
        }
        Ok(Arc::new(Self {
            callback: self.callback.clone(),
            fusion_options: self.fusion_options,
            return_type: self.return_type.clone(),
            return_nullable: self.return_nullable,
            params: children,
            import_schema: self.import_schema.clone(),
            params_schema: OnceCell::new(),
            jcontext: OnceCell::new(),
            expr_string: self.expr_string.clone(),
        }))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "fmt_sql not used")
    }
}

fn invoke_udf(
    jcontext: GlobalRef,
    params_batch: RecordBatch,
    result_schema: SchemaRef,
    returns_record_batch: bool,
) -> Result<ArrayRef> {
    // evaluate via context
    let struct_array = StructArray::from(params_batch);
    let mut export_ffi_array = export_ffi_array(&struct_array);
    let mut import_ffi_array = FFI_ArrowArray::empty();
    jni_call!(AuronUDFWrapperContext(jcontext.as_obj()).eval(
        &mut export_ffi_array as *mut FFI_ArrowArray as i64,
        &mut import_ffi_array as *mut FFI_ArrowArray as i64,
    ) -> ())?;

    // import output from context
    let import_ffi_schema = FFI_ArrowSchema::try_from(result_schema.as_ref())?;
    let import_struct_array =
        make_array(unsafe { from_ffi(import_ffi_array, &import_ffi_schema)? });
    Ok(if returns_record_batch {
        import_struct_array
    } else {
        as_struct_array(&import_struct_array).column(0).clone()
    })
}

#[cfg(test)]
mod tests {
    use datafusion::physical_expr::expressions::Column;

    use super::*;

    fn scalar(id: u8, params: &[usize], max_fields: u32) -> Result<SparkUDFWrapperExpr> {
        let params = params
            .iter()
            .map(|&index| Arc::new(Column::new(&format!("x{index}"), index)) as PhysicalExprRef)
            .collect();
        Ok(SparkUDFWrapperExpr::try_new(
            vec![id],
            DataType::Int32,
            id == 1,
            params,
            format!("f{id}"),
        )?
        .with_fusion_options(max_fields, true))
    }

    #[test]
    fn fusion_deduplicates_inputs_and_preserves_member_bindings() -> Result<()> {
        let a = scalar(0, &[1, 0], 4)?;
        let b = scalar(1, &[0, 1], 4)?;
        let fused = SparkUDFWrapperExpr::fuse(&[&a, &b]).expect("compatible fallbacks should fuse");
        let wrapper = fused
            .downcast_ref::<SparkUDFWrapperExpr>()
            .expect("grouped fallback");
        assert!(wrapper.fusion_options().is_none());
        assert_eq!(wrapper.params, a.params);
        assert!(!wrapper.return_nullable);
        assert!(!wrapper.import_schema.field(0).is_nullable());
        assert!(wrapper.import_schema.field(1).is_nullable());
        let Callback::Fused { members, .. } = &wrapper.callback else {
            return datafusion::common::internal_err!("expected a fused callback");
        };
        assert_eq!(members[0].input_ordinals, [0, 1]);
        assert_eq!(members[1].input_ordinals, [1, 0]);

        let remapped = fused.clone().with_new_children(b.params.clone())?;
        let rebound = remapped
            .downcast_ref::<SparkUDFWrapperExpr>()
            .expect("rebound fallback");
        assert_eq!(rebound.params, b.params);
        assert_ne!(wrapper, rebound);
        assert!(wrapper.callback == rebound.callback);
        Ok(())
    }

    #[test]
    fn fusion_requires_compatible_driver_options_and_combined_field_budget() -> Result<()> {
        let a = scalar(0, &[0], 3)?;
        let b = scalar(1, &[1], 3)?;
        assert!(SparkUDFWrapperExpr::fuse(&[&a, &b]).is_none());
        assert!(SparkUDFWrapperExpr::fuse(&[&a]).is_none());

        let same_input = scalar(1, &[0], 3)?;
        assert!(SparkUDFWrapperExpr::fuse(&[&a, &same_input]).is_some());
        let incompatible = same_input.with_fusion_options(3, false);
        assert!(SparkUDFWrapperExpr::fuse(&[&a, &incompatible]).is_none());
        let disabled = incompatible.with_fusion_options(0, false);
        assert!(SparkUDFWrapperExpr::fuse(&[&a, &disabled]).is_none());
        Ok(())
    }

    #[test]
    fn equality_respects_parameter_order() -> Result<()> {
        let a: PhysicalExprRef = Arc::new(Column::new("a", 0));
        let b: PhysicalExprRef = Arc::new(Column::new("b", 1));
        let wrapper = |params| {
            SparkUDFWrapperExpr::try_new(vec![0], DataType::Utf8, true, params, String::new())
        };
        let ab = wrapper(vec![a.clone(), b.clone()])?;

        assert_eq!(ab, wrapper(vec![a.clone(), b.clone()])?);
        assert_ne!(ab, wrapper(vec![b, a])?);
        Ok(())
    }
}
