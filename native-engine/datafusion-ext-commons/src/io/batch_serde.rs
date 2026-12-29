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
    io::{ErrorKind, Read, Write},
    sync::Arc,
};

use arrow::{array::*, buffer::Buffer, datatypes::*, util::bit_util};
use datafusion::common::Result;

use crate::{
    SliceAsRawBytes, UninitializedInit, df_unimplemented_err,
    io::{
        read_bytes_slice, read_len,
        transpose::{Lanes, inverse_transpose, transpose, transpose_into},
        write_len,
    },
};

pub enum TransposeOpt {
    Disabled,
    Transpose(Box<[u8]>),
}

impl TransposeOpt {
    pub fn with_transpose<'a>(
        num_rows: usize,
        data_types: impl Iterator<Item = &'a DataType>,
    ) -> Self {
        let max_bytes_width = data_types
            .map(Self::data_type_bytes_width)
            .max()
            .unwrap_or(0);
        TransposeOpt::Transpose(Vec::<u8>::uninitialized_init(num_rows * max_bytes_width).into())
    }

    pub fn data_type_bytes_width(dt: &DataType) -> usize {
        match dt {
            DataType::Null => 0,
            DataType::Boolean => 0,
            dt if dt.primitive_width() == Some(1) => 0,
            dt if dt.primitive_width() >= Some(2) => {
                dt.primitive_width().expect("primitive_width must be Some")
            }
            DataType::Utf8 | DataType::Binary => 4,
            DataType::List(f) | DataType::Map(f, _) => {
                Self::data_type_bytes_width(f.data_type()).max(4)
            }
            DataType::Struct(fields) => fields
                .iter()
                .map(|f| Self::data_type_bytes_width(f.data_type()))
                .max()
                .unwrap_or(0),
            _ => 0,
        }
    }
}

pub fn write_batch(num_rows: usize, cols: &[ArrayRef], mut output: impl Write) -> Result<()> {
    // write number of columns and rows
    write_len(num_rows, &mut output)?;

    // write columns
    let mut transpose_opt =
        TransposeOpt::with_transpose(num_rows, cols.iter().map(|col| col.data_type()));
    for col in cols {
        write_array(col, &mut output, &mut transpose_opt)?;
    }
    Ok(())
}

/// One part of a logical record batch serialized by
/// [`write_batches_coalesced`]; `cols` are usually slices of larger arrays.
pub struct WriteBatchRequest {
    pub num_rows: usize,
    pub cols: Vec<ArrayRef>,
}

/// Fused concat + serialize: writes `batches` as one logical record batch of
/// `sum(batches.num_rows)` rows without materializing the concatenation. The
/// stream layout is identical to [`write_batch`] of the concatenated batch, so
/// [`read_batch`] decodes it back into one coalesced batch. Columns of nested
/// types fall back to a physical concat of just that column.
pub fn write_batches_coalesced<W: Write>(
    batches: &[WriteBatchRequest],
    mut output: W,
) -> Result<()> {
    if batches.is_empty() {
        return Ok(());
    }
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    let num_cols = batches[0].cols.len();
    write_len(total_rows, &mut output)?;

    let mut transpose_opt = TransposeOpt::with_transpose(
        total_rows,
        batches[0].cols.iter().map(|col| col.data_type()),
    );
    for col_idx in 0..num_cols {
        let parts = batches
            .iter()
            .map(|batch| batch.cols[col_idx].as_ref())
            .collect::<Vec<_>>();
        write_column_coalesced(&parts, total_rows, &mut output, &mut transpose_opt)?;
    }
    Ok(())
}

/// Writes one logical column assembled from `parts` in row concatenation
/// order, mirroring [`write_array`]'s per-type stream layout.
fn write_column_coalesced<W: Write>(
    parts: &[&dyn Array],
    total_rows: usize,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    macro_rules! write_primitive_coalesced {
        ($ty:ident) => {{
            write_primitive_coalesced_impl::<paste::paste! {[<$ty Type>]}, _>(
                parts,
                total_rows,
                output,
                transpose_opt,
            )?
        }};
    }
    match parts[0].data_type() {
        DataType::Null => {}
        DataType::Boolean => {
            write_nulls_coalesced(parts, total_rows, output)?;
            let values_bits = combine_bits(
                parts.iter().map(|col| {
                    let data = col.to_data();
                    (data.buffers()[0].clone(), col.offset(), col.len())
                }),
                total_rows,
            );
            output.write_all(&values_bits)?;
        }
        DataType::Int8 => write_primitive_coalesced!(Int8),
        DataType::Int16 => write_primitive_coalesced!(Int16),
        DataType::Int32 => write_primitive_coalesced!(Int32),
        DataType::Int64 => write_primitive_coalesced!(Int64),
        DataType::UInt8 => write_primitive_coalesced!(UInt8),
        DataType::UInt16 => write_primitive_coalesced!(UInt16),
        DataType::UInt32 => write_primitive_coalesced!(UInt32),
        DataType::UInt64 => write_primitive_coalesced!(UInt64),
        DataType::Float32 => write_primitive_coalesced!(Float32),
        DataType::Float64 => write_primitive_coalesced!(Float64),
        DataType::Decimal128(..) => write_primitive_coalesced!(Decimal128),
        DataType::Date32 => write_primitive_coalesced!(Date32),
        DataType::Date64 => write_primitive_coalesced!(Date64),
        DataType::Timestamp(TimeUnit::Second, _) => write_primitive_coalesced!(TimestampSecond),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            write_primitive_coalesced!(TimestampMillisecond)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            write_primitive_coalesced!(TimestampMicrosecond)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            write_primitive_coalesced!(TimestampNanosecond)
        }
        DataType::Utf8 => write_bytes_coalesced::<GenericStringType<i32>, _>(
            parts,
            total_rows,
            output,
            transpose_opt,
        )?,
        DataType::Binary => write_bytes_coalesced::<GenericBinaryType<i32>, _>(
            parts,
            total_rows,
            output,
            transpose_opt,
        )?,
        // nested/unsupported types: concat just this column and reuse the
        // single-array writer
        _ => {
            let concat = arrow::compute::concat(&parts.iter().copied().collect::<Vec<_>>())?;
            write_array(concat.as_ref(), output, transpose_opt)?;
        }
    }
    Ok(())
}

fn write_primitive_coalesced_impl<PT: ArrowPrimitiveType, W: Write>(
    parts: &[&dyn Array],
    total_rows: usize,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()>
where
    PT::Native: Lanes,
{
    write_nulls_coalesced(parts, total_rows, output)?;
    let byte_width = PT::Native::get_byte_width();
    if let TransposeOpt::Transpose(buffer) = transpose_opt
        && byte_width > 1
    {
        // transpose every part straight into its row range of the logical
        // block, so no concatenated copy of the values is needed
        let buffer = &mut buffer[..byte_width * total_rows];
        let mut row_offset = 0;
        for col in parts {
            let array = as_primitive_array::<PT>(*col);
            transpose_into(&array.values()[..], buffer, total_rows, row_offset);
            row_offset += array.len();
        }
        output.write_all(buffer)?;
    } else {
        for col in parts {
            let array = as_primitive_array::<PT>(*col);
            output.write_all(array.values().as_raw_bytes())?;
        }
    }
    Ok(())
}

fn write_bytes_coalesced<T: ByteArrayType<Offset = i32>, W: Write>(
    parts: &[&dyn Array],
    total_rows: usize,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    write_nulls_coalesced(parts, total_rows, output)?;

    // one logical offsets array: per-row value lengths of all parts in row
    // concatenation order
    let mut lens = Vec::with_capacity(total_rows);
    for col in parts {
        let array = col
            .as_any()
            .downcast_ref::<GenericByteArray<T>>()
            .expect("expected a byte array");
        lens.extend(
            array
                .value_offsets()
                .windows(2)
                .map(|bounds| bounds[1] - bounds[0]),
        );
    }
    write_lens(&lens, output, transpose_opt)?;

    // value bytes concatenate as-is in row order
    for col in parts {
        let array = col
            .as_any()
            .downcast_ref::<GenericByteArray<T>>()
            .expect("expected a byte array");
        let offsets = array.value_offsets();
        let first = offsets[0] as usize;
        let last = offsets[offsets.len() - 1] as usize;
        output.write_all(&array.value_data()[first..last])?;
    }
    Ok(())
}

/// Writes the combined null bitmap of a logical column assembled from `parts`:
/// one `has_nulls` marker followed by the concatenated bitmap, with rows of
/// null-free parts counted as valid.
fn write_nulls_coalesced<W: Write>(
    parts: &[&dyn Array],
    total_rows: usize,
    output: &mut W,
) -> Result<()> {
    if !parts.iter().any(|col| col.nulls().is_some()) {
        write_len(0, output)?;
        return Ok(());
    }
    write_len(1, output)?;
    let mut bitmap = vec![0u8; total_rows.div_ceil(8)];
    let mut row_offset = 0;
    for col in parts {
        match col.nulls() {
            Some(nulls) => copy_bits(
                &mut bitmap,
                row_offset,
                nulls.buffer(),
                nulls.offset(),
                col.len(),
            ),
            None => set_bits(&mut bitmap, row_offset, col.len()),
        }
        row_offset += col.len();
    }
    output.write_all(&bitmap)?;
    Ok(())
}

/// Concatenates per-part bit ranges into one bit-packed buffer.
fn combine_bits(parts: impl Iterator<Item = (Buffer, usize, usize)>, total_bits: usize) -> Vec<u8> {
    let mut bits = vec![0u8; total_bits.div_ceil(8)];
    let mut bit_offset = 0;
    for (buffer, offset, len) in parts {
        copy_bits(&mut bits, bit_offset, &buffer, offset, len);
        bit_offset += len;
    }
    bits
}

/// Copies `len` bits starting at bit `src_offset` of `src` to bit `dst_offset`
/// of `dst`; trailing padding bits of `dst` are left 0.
fn copy_bits(dst: &mut [u8], dst_offset: usize, src: &Buffer, src_offset: usize, len: usize) {
    if len == 0 {
        return;
    }
    if dst_offset.is_multiple_of(8) && src_offset.is_multiple_of(8) {
        let (dst_byte, src_byte) = (dst_offset / 8, src_offset / 8);
        let full_bytes = len / 8;
        dst[dst_byte..dst_byte + full_bytes].copy_from_slice(&src[src_byte..src_byte + full_bytes]);
        let remainder = len % 8;
        if remainder != 0 {
            dst[dst_byte + full_bytes] |= src[src_byte + full_bytes] & ((1u8 << remainder) - 1);
        }
    } else {
        bit_util::apply_bitwise_binary_op(dst, dst_offset, src, src_offset, len, |a, b| a | b);
    }
}

/// Sets `len` bits of `dst` starting at bit `dst_offset`.
fn set_bits(dst: &mut [u8], dst_offset: usize, len: usize) {
    if len == 0 {
        return;
    }
    let mut offset = dst_offset;
    let mut remaining = len;
    let bit_offset = offset % 8;
    if bit_offset != 0 {
        let head_len = remaining.min(8 - bit_offset);
        dst[offset / 8] |= ((1u8 << head_len) - 1) << bit_offset;
        offset += head_len;
        remaining -= head_len;
    }
    let full_bytes = remaining / 8;
    let byte_offset = offset / 8;
    dst[byte_offset..byte_offset + full_bytes].fill(0xff);
    let remainder = remaining % 8;
    if remainder != 0 {
        dst[byte_offset + full_bytes] |= (1u8 << remainder) - 1;
    }
}

pub fn read_batch(
    mut input: impl Read,
    schema: &SchemaRef,
) -> Result<Option<(usize, Vec<ArrayRef>)>> {
    // read number of columns and rows
    let num_rows = match read_len(&mut input) {
        Ok(n) => n,
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    };

    // read columns
    let mut transpose_opt =
        TransposeOpt::with_transpose(num_rows, schema.fields().iter().map(|f| f.data_type()));
    let cols = schema
        .fields()
        .into_iter()
        .map(|field| read_array(&mut input, field.data_type(), num_rows, &mut transpose_opt))
        .collect::<Result<_>>()?;
    Ok(Some((num_rows, cols)))
}

pub fn write_array<W: Write>(
    array: &dyn Array,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    macro_rules! write_primitive {
        ($ty:ident) => {{
            write_primitive_array(
                as_primitive_array::<paste::paste! {[<$ty Type>]}>(array),
                output,
                transpose_opt,
            )?
        }};
    }
    match array.data_type() {
        DataType::Null => {}
        DataType::Boolean => write_boolean_array(as_boolean_array(array), output)?,
        DataType::Int8 => write_primitive!(Int8),
        DataType::Int16 => write_primitive!(Int16),
        DataType::Int32 => write_primitive!(Int32),
        DataType::Int64 => write_primitive!(Int64),
        DataType::UInt8 => write_primitive!(UInt8),
        DataType::UInt16 => write_primitive!(UInt16),
        DataType::UInt32 => write_primitive!(UInt32),
        DataType::UInt64 => write_primitive!(UInt64),
        DataType::Float32 => write_primitive!(Float32),
        DataType::Float64 => write_primitive!(Float64),
        DataType::Decimal128(..) => write_primitive!(Decimal128),
        DataType::Utf8 => write_bytes_array(as_string_array(array), output, transpose_opt)?,
        DataType::Binary => {
            write_bytes_array(as_generic_binary_array::<i32>(array), output, transpose_opt)?
        }
        DataType::Date32 => write_primitive!(Date32),
        DataType::Date64 => write_primitive!(Date64),
        DataType::Timestamp(TimeUnit::Second, _) => write_primitive!(TimestampSecond),
        DataType::Timestamp(TimeUnit::Millisecond, _) => write_primitive!(TimestampMillisecond),
        DataType::Timestamp(TimeUnit::Microsecond, _) => write_primitive!(TimestampMicrosecond),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => write_primitive!(TimestampNanosecond),
        DataType::List(_field) => write_list_array(as_list_array(array), output, transpose_opt)?,
        DataType::Map(..) => write_map_array(as_map_array(array), output, transpose_opt)?,
        DataType::Struct(_) => write_struct_array(as_struct_array(array), output, transpose_opt)?,
        other => df_unimplemented_err!("unsupported data type: {other}")?,
    }
    Ok(())
}

pub fn read_array<R: Read>(
    input: &mut R,
    data_type: &DataType,
    num_rows: usize,
    transpose_opt: &mut TransposeOpt,
) -> Result<ArrayRef> {
    macro_rules! read_primitive {
        ($ty:ident) => {{ read_primitive_array::<_, paste::paste! {[<$ty Type>]}>(num_rows, input, transpose_opt)? }};
    }
    Ok(match data_type {
        DataType::Null => Arc::new(NullArray::new(num_rows)),
        DataType::Boolean => read_boolean_array(num_rows, input)?,
        DataType::Int8 => read_primitive!(Int8),
        DataType::Int16 => read_primitive!(Int16),
        DataType::Int32 => read_primitive!(Int32),
        DataType::Int64 => read_primitive!(Int64),
        DataType::UInt8 => read_primitive!(UInt8),
        DataType::UInt16 => read_primitive!(UInt16),
        DataType::UInt32 => read_primitive!(UInt32),
        DataType::UInt64 => read_primitive!(UInt64),
        DataType::Float32 => read_primitive!(Float32),
        DataType::Float64 => read_primitive!(Float64),
        DataType::Decimal128(prec, scale) => Arc::new(
            as_primitive_array::<Decimal128Type>(&read_primitive!(Decimal128))
                .clone()
                .with_precision_and_scale(*prec, *scale)?,
        ),
        DataType::Date32 => read_primitive!(Date32),
        DataType::Date64 => read_primitive!(Date64),
        DataType::Timestamp(TimeUnit::Second, _) => read_primitive!(TimestampSecond),
        DataType::Timestamp(TimeUnit::Millisecond, _) => read_primitive!(TimestampMillisecond),
        DataType::Timestamp(TimeUnit::Microsecond, _) => read_primitive!(TimestampMicrosecond),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => read_primitive!(TimestampNanosecond),
        DataType::Utf8 => read_bytes_array(num_rows, input, DataType::Utf8, transpose_opt)?,
        DataType::Binary => read_bytes_array(num_rows, input, DataType::Binary, transpose_opt)?,
        DataType::List(list_field) => read_list_array(num_rows, input, list_field, transpose_opt)?,
        DataType::Map(map_field, is_sorted) => {
            read_map_array(num_rows, input, map_field, *is_sorted, transpose_opt)?
        }
        DataType::Struct(fields) => read_struct_array(num_rows, input, fields, transpose_opt)?,
        other => df_unimplemented_err!("unsupported data type: {other}")?,
    })
}

fn write_bits_buffer<W: Write>(
    buffer: &Buffer,
    bits_offset: usize,
    bits_len: usize,
    output: &mut W,
) -> Result<()> {
    let mut out_buffer = vec![0u8; bits_len.div_ceil(8)];
    let in_ptr = buffer.as_ptr();
    let out_ptr = out_buffer.as_mut_ptr();

    for i in 0..bits_len {
        unsafe {
            if arrow::util::bit_util::get_bit_raw(in_ptr, bits_offset + i) {
                arrow::util::bit_util::set_bit_raw(out_ptr, i);
            }
        }
    }
    output.write_all(&out_buffer)?;
    Ok(())
}

fn read_bits_buffer<R: Read>(input: &mut R, bits_len: usize) -> Result<Buffer> {
    let buf = read_bytes_slice(input, bits_len.div_ceil(8))?;
    Ok(Buffer::from_vec(buf.into()))
}

fn write_offsets<W: Write>(
    output: &mut W,
    offsets: &[i32],
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    let lens = offsets
        .iter()
        .zip(&offsets[1..])
        .map(|(beg, end)| end - beg)
        .collect::<Vec<_>>();
    write_lens(&lens, output, transpose_opt)
}

fn write_lens<W: Write>(
    lens: &[i32],
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    if let TransposeOpt::Transpose(buffer) = transpose_opt {
        transpose(lens, &mut buffer[..4 * lens.len()]);
        output.write_all(buffer[..4 * lens.len()].as_ref())?;
    } else {
        output.write_all(lens.as_raw_bytes())?;
    }
    Ok(())
}

fn read_offsets<R: Read>(
    input: &mut R,
    num_rows: usize,
    transpose_opt: &mut TransposeOpt,
) -> Result<Vec<i32>> {
    let mut lens: Vec<i32> = Vec::uninitialized_init(num_rows + 1);

    if let TransposeOpt::Transpose(buffer) = transpose_opt {
        input.read_exact(buffer[..4 * num_rows].as_mut())?;
        inverse_transpose(&buffer[..4 * num_rows], &mut lens[..num_rows]);
    } else {
        input.read_exact(lens[..num_rows].as_raw_bytes_mut())?;
    }
    lens[num_rows] = 0;

    let mut offsets = lens;
    let mut cur_offset = 0;
    for offset in &mut offsets {
        cur_offset += *offset;
        *offset = cur_offset - *offset;
    }
    Ok(offsets)
}

fn write_primitive_array<W: Write, PT: ArrowPrimitiveType>(
    array: &PrimitiveArray<PT>,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()>
where
    PT::Native: Lanes,
{
    let len = array.len();
    let array_data = array.to_data();
    if let Some(null_buffer) = array_data.nulls() {
        write_len(1, output)?;
        write_bits_buffer(
            null_buffer.buffer(),
            null_buffer.offset(),
            null_buffer.len(),
            output,
        )?;
    } else {
        write_len(0, output)?;
    }

    let byte_width = PT::Native::get_byte_width();
    if let TransposeOpt::Transpose(buffer) = transpose_opt
        && byte_width > 1
    {
        transpose(
            &array_data.buffer::<PT::Native>(0)[..len],
            &mut buffer[..byte_width * array.len()],
        );
        output.write_all(buffer[..byte_width * array.len()].as_ref())?;
    } else {
        output.write_all(array_data.buffer::<PT::Native>(0)[..len].as_raw_bytes())?;
    }
    Ok(())
}

fn read_primitive_array<R: Read, PT: ArrowPrimitiveType>(
    num_rows: usize,
    input: &mut R,
    transpose_opt: &mut TransposeOpt,
) -> Result<ArrayRef>
where
    PT::Native: Lanes,
{
    let has_null_buffer = read_len(input)? == 1;
    let null_buffer: Option<Buffer> = if has_null_buffer {
        Some(read_bits_buffer(input, num_rows)?)
    } else {
        None
    };

    let mut values: Vec<PT::Native> = Vec::uninitialized_init(num_rows);
    let byte_width = PT::Native::get_byte_width();
    if let TransposeOpt::Transpose(buffer) = transpose_opt
        && byte_width > 1
    {
        input.read_exact(buffer[..byte_width * num_rows].as_mut())?;
        inverse_transpose(&buffer[..byte_width * num_rows], &mut values);
    } else {
        input.read_exact(values.as_raw_bytes_mut())?;
    }

    let array_data = ArrayData::try_new(
        PT::DATA_TYPE,
        num_rows,
        null_buffer,
        0,
        vec![Buffer::from_vec(values)],
        vec![],
    )?;
    Ok(make_array(array_data))
}

fn write_list_array<W: Write>(
    array: &ListArray,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    if let Some(null_buffer) = array.to_data().nulls() {
        write_len(1, output)?;
        write_bits_buffer(
            null_buffer.buffer(),
            null_buffer.offset(),
            null_buffer.len(),
            output,
        )?;
    } else {
        write_len(0, output)?;
    }

    let value_offsets = array.value_offsets();
    write_offsets(output, value_offsets, transpose_opt)?;

    let values = array.values().slice(
        value_offsets[0] as usize,
        value_offsets[array.len()] as usize - value_offsets[0] as usize,
    );
    write_array(
        &values,
        output,
        &mut TransposeOpt::with_transpose(values.len(), std::iter::once(&array.value_type())),
    )?;
    Ok(())
}

fn read_list_array<R: Read>(
    num_rows: usize,
    input: &mut R,
    list_field: &FieldRef,
    transpose_opt: &mut TransposeOpt,
) -> Result<ArrayRef> {
    let has_null_buffer = read_len(input)? == 1;
    let null_buffer: Option<Buffer> = if has_null_buffer {
        Some(read_bits_buffer(input, num_rows)?)
    } else {
        None
    };

    let offsets = read_offsets(input, num_rows, transpose_opt)?;
    let values_len = offsets.last().cloned().expect("offsets must be non-empty") as usize;
    let offsets_buffer: Buffer = Buffer::from_vec(offsets);
    let values = read_array(
        input,
        list_field.data_type(),
        values_len,
        &mut TransposeOpt::with_transpose(values_len, std::iter::once(list_field.data_type())),
    )?;

    let array_data = ArrayData::try_new(
        DataType::List(list_field.clone()),
        num_rows,
        null_buffer,
        0,
        vec![offsets_buffer],
        vec![values.into_data()],
    )?;
    Ok(make_array(array_data))
}

fn write_map_array<W: Write>(
    array: &MapArray,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    let array_data = array.to_data();
    if let Some(null_buffer) = array_data.nulls() {
        write_len(1, output)?;
        write_bits_buffer(
            null_buffer.buffer(),
            null_buffer.offset(),
            null_buffer.len(),
            output,
        )?;
    } else {
        write_len(0, output)?;
    }

    let value_offsets = array.value_offsets();
    write_offsets(output, value_offsets, transpose_opt)?;

    let first_offset = value_offsets
        .first()
        .cloned()
        .expect("value_offsets must be non-empty") as usize;
    let entries_len = value_offsets
        .last()
        .cloned()
        .expect("value_offsets must be non-empty") as usize
        - first_offset;
    let keys = array.keys().slice(first_offset, entries_len);
    let values = array.values().slice(first_offset, entries_len);

    let mut child_transpose_opt =
        TransposeOpt::with_transpose(entries_len, std::iter::once(array.data_type()));
    write_array(&keys, output, &mut child_transpose_opt)?;
    write_array(&values, output, &mut child_transpose_opt)?;
    Ok(())
}

fn read_map_array<R: Read>(
    num_rows: usize,
    input: &mut R,
    map_field: &FieldRef,
    is_sorted: bool,
    transpose_opt: &mut TransposeOpt,
) -> Result<ArrayRef> {
    let has_null_buffer = read_len(input)? == 1;
    let null_buffer: Option<Buffer> = if has_null_buffer {
        Some(read_bits_buffer(input, num_rows)?)
    } else {
        None
    };

    let offsets = read_offsets(input, num_rows, transpose_opt)?;
    let entries_len = offsets.last().cloned().expect("offsets must be non-empty") as usize;
    let offsets_buffer = Buffer::from_vec(offsets);

    // build inner struct
    let mut child_transpose_opt =
        TransposeOpt::with_transpose(entries_len, std::iter::once(map_field.data_type()));
    let kv_fields = match map_field.data_type() {
        DataType::Struct(fields) => fields,
        _ => unreachable!(),
    };
    let key_values: Vec<ArrayRef> = kv_fields
        .iter()
        .map(|f| read_array(input, f.data_type(), entries_len, &mut child_transpose_opt))
        .collect::<Result<_>>()?;

    let struct_array_data = ArrayData::try_new(
        DataType::Struct(kv_fields.clone()),
        entries_len,
        None,
        0,
        vec![],
        key_values.into_iter().map(|c| c.into_data()).collect(),
    )?;

    // build map
    let array_data = ArrayData::try_new(
        DataType::Map(map_field.clone(), is_sorted),
        num_rows,
        null_buffer,
        0,
        vec![offsets_buffer],
        vec![struct_array_data],
    )?;
    Ok(make_array(array_data))
}

fn write_struct_array<W: Write>(
    array: &StructArray,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    let array_data = array.to_data();
    if let Some(null_buffer) = array_data.nulls() {
        write_len(1, output)?;
        write_bits_buffer(
            null_buffer.buffer(),
            null_buffer.offset(),
            null_buffer.len(),
            output,
        )?;
    } else {
        write_len(0, output)?;
    }
    for column in array.columns() {
        write_array(&column, output, transpose_opt)?;
    }
    Ok(())
}

fn read_struct_array<R: Read>(
    num_rows: usize,
    input: &mut R,
    fields: &Fields,
    transpose_opt: &mut TransposeOpt,
) -> Result<ArrayRef> {
    let has_null_buffer = read_len(input)? == 1;
    let null_buffer: Option<Buffer> = if has_null_buffer {
        Some(read_bits_buffer(input, num_rows)?)
    } else {
        None
    };

    let child_arrays: Vec<ArrayRef> = fields
        .iter()
        .map(|field| read_array(input, field.data_type(), num_rows, transpose_opt))
        .collect::<Result<_>>()?;

    let array_data = ArrayData::try_new(
        DataType::Struct(fields.clone()),
        num_rows,
        null_buffer,
        0,
        vec![],
        child_arrays.into_iter().map(|c| c.into_data()).collect(),
    )?;
    Ok(make_array(array_data))
}

fn write_boolean_array<W: Write>(array: &BooleanArray, output: &mut W) -> Result<()> {
    let array_data = array.to_data();
    if let Some(null_buffer) = array_data.nulls() {
        write_len(1, output)?;
        write_bits_buffer(
            null_buffer.buffer(),
            null_buffer.offset(),
            null_buffer.len(),
            output,
        )?;
    } else {
        write_len(0, output)?;
    }
    write_bits_buffer(
        &array_data.buffers()[0],
        array.offset(),
        array.len(),
        output,
    )?;
    Ok(())
}

fn read_boolean_array<R: Read>(num_rows: usize, input: &mut R) -> Result<ArrayRef> {
    let has_null_buffer = read_len(input)? == 1;
    let null_buffer: Option<Buffer> = if has_null_buffer {
        Some(read_bits_buffer(input, num_rows)?)
    } else {
        None
    };

    let data_buffers: Vec<Buffer> = {
        let data_buffer = read_bits_buffer(input, num_rows)?;
        vec![data_buffer]
    };

    let array_data = ArrayData::try_new(
        DataType::Boolean,
        num_rows,
        null_buffer,
        0,
        data_buffers,
        vec![],
    )?;
    Ok(make_array(array_data))
}

fn write_bytes_array<T: ByteArrayType<Offset = i32>, W: Write>(
    array: &GenericByteArray<T>,
    output: &mut W,
    transpose_opt: &mut TransposeOpt,
) -> Result<()> {
    if let Some(null_buffer) = array.to_data().nulls() {
        write_len(1, output)?;
        write_bits_buffer(
            null_buffer.buffer(),
            null_buffer.offset(),
            null_buffer.len(),
            output,
        )?;
    } else {
        write_len(0, output)?;
    }

    let value_offsets = array.value_offsets();
    write_offsets(output, value_offsets, transpose_opt)?;

    let first_offset = value_offsets
        .first()
        .cloned()
        .expect("value_offsets must be non-empty") as usize;
    let last_offset = value_offsets
        .last()
        .cloned()
        .expect("value_offsets must be non-empty") as usize;
    output.write_all(&array.value_data()[first_offset..last_offset])?;
    Ok(())
}

fn read_bytes_array<R: Read>(
    num_rows: usize,
    input: &mut R,
    data_type: DataType,
    transpose_opt: &mut TransposeOpt,
) -> Result<ArrayRef> {
    let has_null_buffer = read_len(input)? == 1;
    let null_buffer: Option<Buffer> = if has_null_buffer {
        Some(read_bits_buffer(input, num_rows)?)
    } else {
        None
    };

    let offsets = read_offsets(input, num_rows, transpose_opt)?;
    let values_len = offsets.last().cloned().expect("offsets must be non-empty") as usize;
    let offsets_buffer = Buffer::from_vec(offsets);

    let data_buffer = Buffer::from_vec(read_bytes_slice(input, values_len)?.into());
    let array_data = ArrayData::try_new(
        data_type,
        num_rows,
        null_buffer,
        0,
        vec![offsets_buffer, data_buffer],
        vec![],
    )?;
    Ok(make_array(array_data))
}

#[cfg(test)]
mod test {
    use std::{io::Cursor, sync::Arc};

    use arrow::{array::*, datatypes::*, record_batch::RecordBatch};
    use datafusion::{assert_batches_eq, common::Result};

    use super::{combine_bits, copy_bits, set_bits};
    use crate::io::{
        batch_serde::{WriteBatchRequest, read_batch, write_batch, write_batches_coalesced},
        recover_named_batch,
    };

    #[test]
    fn test_copy_bits_offsets_and_boundaries() {
        for pattern in [0u8, 0xff, 0xa5] {
            let source = arrow::buffer::Buffer::from(
                (0..34)
                    .map(|i| pattern.rotate_left(i % 8))
                    .collect::<Vec<_>>(),
            )
            .slice(1);
            for src_offset in 0..16 {
                for dst_offset in 0usize..16 {
                    for len in 0..=160 {
                        let mut expected = vec![0u8; (dst_offset + len).div_ceil(8) + 2];
                        for bit in 0..dst_offset {
                            arrow::util::bit_util::set_bit(&mut expected, bit);
                        }
                        let mut actual = expected.clone();
                        for bit in 0..len {
                            if arrow::util::bit_util::get_bit(&source, src_offset + bit) {
                                arrow::util::bit_util::set_bit(&mut expected, dst_offset + bit);
                            }
                        }
                        copy_bits(&mut actual, dst_offset, &source, src_offset, len);
                        assert_eq!(actual, expected, "{src_offset}, {dst_offset}, {len}");
                    }
                }
            }
        }
    }

    #[test]
    fn test_set_bits_offsets_and_boundaries() {
        for dst_offset in 0usize..16 {
            for len in 0..=160 {
                let mut expected = vec![0u8; (dst_offset + len).div_ceil(8) + 2];
                for bit in 0..dst_offset {
                    if bit % 2 == 0 {
                        arrow::util::bit_util::set_bit(&mut expected, bit);
                    }
                }
                let mut actual = expected.clone();
                for bit in dst_offset..dst_offset + len {
                    arrow::util::bit_util::set_bit(&mut expected, bit);
                }
                set_bits(&mut actual, dst_offset, len);
                assert_eq!(actual, expected, "{dst_offset}, {len}");
            }
        }
    }

    #[test]
    fn test_combine_bits_fragmented_ranges() {
        let source = arrow::buffer::Buffer::from(vec![0xa5u8; 64]);
        for offset in 0..8 {
            for lengths in [vec![0, 1, 7, 64, 0, 3, 65], vec![1; 128], vec![0; 8]] {
                let total_bits = lengths.iter().sum::<usize>();
                let mut expected = vec![0u8; total_bits.div_ceil(8)];
                let mut dst_offset = 0;
                for &len in &lengths {
                    for bit in 0..len {
                        if arrow::util::bit_util::get_bit(&source, offset + bit) {
                            arrow::util::bit_util::set_bit(&mut expected, dst_offset + bit);
                        }
                    }
                    dst_offset += len;
                }
                let actual = combine_bits(
                    lengths.into_iter().map(|len| (source.clone(), offset, len)),
                    total_bits,
                );
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn test_coalesced_bitmaps_with_mixed_nulls() -> Result<()> {
        let nullable: ArrayRef = Arc::new(Int32Array::from(
            (0..96)
                .map(|i| if i % 3 == 0 { None } else { Some(i) })
                .collect::<Vec<_>>(),
        ));
        let non_nullable: ArrayRef = Arc::new(Int32Array::from((0..96).collect::<Vec<_>>()));
        let boolean: ArrayRef = Arc::new(BooleanArray::from(
            (0..96).map(|i| i % 3 == 0).collect::<Vec<_>>(),
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("int", DataType::Int32, true),
            Field::new("bool", DataType::Boolean, false),
        ]));
        for offset in 0..8 {
            for len in [0usize, 1, 7, 8, 9, 63, 64, 65] {
                let requests = [
                    (nullable.clone(), len),
                    (non_nullable.clone(), 3),
                    (nullable.clone(), 9),
                ]
                .into_iter()
                .map(|(array, num_rows)| WriteBatchRequest {
                    num_rows,
                    cols: vec![
                        array.slice(offset, num_rows),
                        boolean.slice(offset, num_rows),
                    ],
                })
                .collect::<Vec<_>>();
                let columns = (0..2)
                    .map(|index| {
                        let parts = requests
                            .iter()
                            .map(|request| request.cols[index].as_ref())
                            .collect::<Vec<_>>();
                        Ok(arrow::compute::concat(&parts)?)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let expected_batch = RecordBatch::try_new(schema.clone(), columns)?;
                let mut expected = vec![];
                write_batch(
                    expected_batch.num_rows(),
                    expected_batch.columns(),
                    &mut expected,
                )?;
                let mut actual = vec![];
                write_batches_coalesced(&requests, &mut actual)?;
                assert_eq!(actual, expected);
                let (num_rows, cols) =
                    read_batch(&mut Cursor::new(actual), &schema)?.expect("non-empty");
                assert_eq!(num_rows, expected_batch.num_rows());
                assert_eq!(RecordBatch::try_new(schema.clone(), cols)?, expected_batch);
            }
        }
        Ok(())
    }

    #[test]
    fn test_write_batches_coalesced_matches_concat() -> Result<()> {
        let int64: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(1),
            None,
            Some(3),
            Some(4),
            None,
            Some(6),
            Some(7),
            Some(8),
            None,
            Some(10),
        ]));
        let int8: ArrayRef = Arc::new(Int8Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]));
        let uint32: ArrayRef = Arc::new(UInt32Array::from(vec![
            10, 20, 30, 40, 50, 60, 70, 80, 90, 100,
        ]));
        let s: ArrayRef = Arc::new(StringArray::from(vec![
            Some("hello"),
            None,
            Some(""),
            Some("世界"),
            Some("x"),
            None,
            Some("yy"),
            Some("zzz"),
            None,
            Some(""),
        ]));
        let b: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            None,
            Some(false),
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(true),
            None,
            Some(false),
        ]));
        let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            (0..10).map(|i| {
                if i % 3 == 0 {
                    None
                } else {
                    Some(vec![Some(i), Some(i * 2)])
                }
            }),
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("int64", DataType::Int64, true),
            Field::new("int8", DataType::Int8, true),
            Field::new("uint32", DataType::UInt32, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("b", DataType::Boolean, true),
            Field::new(
                "list",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ]));
        let source = RecordBatch::try_new(schema.clone(), vec![int64, int8, uint32, s, b, list])?;

        // cut into slices with non-zero offsets, including one empty part
        let cuts = [(0, 3), (3, 0), (3, 4), (7, 3)];
        let requests = cuts
            .iter()
            .map(|&(offset, len)| {
                let sliced = source.slice(offset, len);
                WriteBatchRequest {
                    num_rows: len,
                    cols: sliced.columns().to_vec(),
                }
            })
            .collect::<Vec<_>>();

        // expected: serialize the physically concatenated batch
        let mut concated_cols = Vec::new();
        for col_idx in 0..source.num_columns() {
            let parts = requests
                .iter()
                .map(|batch| batch.cols[col_idx].as_ref())
                .collect::<Vec<_>>();
            concated_cols.push(arrow::compute::concat(&parts)?);
        }
        let concated = RecordBatch::try_new(schema.clone(), concated_cols)?;
        assert_eq!(concated, source);

        let mut expected = vec![];
        write_batch(concated.num_rows(), concated.columns(), &mut expected)?;
        let mut actual = vec![];
        write_batches_coalesced(&requests, &mut actual)?;
        assert_eq!(actual, expected);

        // the stream decodes back into one coalesced batch
        let (num_rows, cols) = read_batch(&mut Cursor::new(actual), &schema)?.expect("non-empty");
        assert_eq!(num_rows, source.num_rows());
        assert_eq!(RecordBatch::try_new(schema, cols)?, concated);
        Ok(())
    }

    #[test]
    fn test_write_and_read_batch() -> Result<()> {
        let array1: ArrayRef = Arc::new(StringArray::from_iter([
            Some("20220101".to_owned()),
            Some("20220102你好🍹".to_owned()),
            Some("你好🍹20220103".to_owned()),
            None,
        ]));
        let array2: ArrayRef = Arc::new(UInt64Array::from_iter([
            Some(1000),
            Some(2000),
            Some(3000),
            None,
        ]));
        let array3: ArrayRef = Arc::new(BooleanArray::from_iter([
            Some(true),
            Some(false),
            None,
            None,
        ]));
        let batch = RecordBatch::try_from_iter_with_nullable(vec![
            ("str", array1, true),
            ("u64", array2, true),
            ("bool", array3, true),
        ])?;

        // test read after write
        let mut buf = vec![];
        write_batch(batch.num_rows(), batch.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_eq!(
            recover_named_batch(decoded_num_rows, &decoded_cols, batch.schema())?,
            batch
        );

        // test read after write sliced
        let sliced = batch.slice(1, 2);
        let mut buf = vec![];
        write_batch(sliced.num_rows(), sliced.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_eq!(
            recover_named_batch(decoded_num_rows, &decoded_cols, batch.schema())?,
            sliced
        );
        Ok(())
    }

    #[test]
    fn test_write_and_read_batch_for_list() -> Result<()> {
        let data = vec![
            Some(vec![Some(0), Some(1), Some(2)]),
            None,
            Some(vec![Some(3), None, Some(5)]),
            Some(vec![Some(6), Some(7)]),
        ];
        let list_array: ArrayRef =
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(data));
        let batch = RecordBatch::try_from_iter_with_nullable(vec![
            ("list1", list_array.clone(), true),
            ("list2", list_array.clone(), true),
        ])?;

        assert_batches_eq!(
            [
                "+-----------+-----------+",
                "| list1     | list2     |",
                "+-----------+-----------+",
                "| [0, 1, 2] | [0, 1, 2] |",
                "|           |           |",
                "| [3, , 5]  | [3, , 5]  |",
                "| [6, 7]    | [6, 7]    |",
                "+-----------+-----------+"
            ],
            std::slice::from_ref(&batch)
        );

        // test read after write
        let mut buf = vec![];
        write_batch(batch.num_rows(), batch.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_batches_eq!(
            [
                "+-----------+-----------+",
                "| list1     | list2     |",
                "+-----------+-----------+",
                "| [0, 1, 2] | [0, 1, 2] |",
                "|           |           |",
                "| [3, , 5]  | [3, , 5]  |",
                "| [6, 7]    | [6, 7]    |",
                "+-----------+-----------+"
            ],
            &[recover_named_batch(
                decoded_num_rows,
                &decoded_cols,
                batch.schema()
            )?]
        );

        // test read after write sliced
        let sliced = batch.slice(1, 2);
        let mut buf = vec![];
        write_batch(sliced.num_rows(), sliced.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_batches_eq!(
            [
                "+----------+----------+",
                "| list1    | list2    |",
                "+----------+----------+",
                "|          |          |",
                "| [3, , 5] | [3, , 5] |",
                "+----------+----------+"
            ],
            &[recover_named_batch(
                decoded_num_rows,
                &decoded_cols,
                sliced.schema()
            )?]
        );
        Ok(())
    }

    #[test]
    fn test_write_and_read_batch_for_map() -> Result<()> {
        let map_array: ArrayRef = Arc::new(MapArray::new_from_strings(
            ["00", "11", "22", "33", "44", "55", "66", "77"].into_iter(),
            &StringArray::from(vec![
                Some("aa"),
                None,
                Some("cc"),
                Some("dd"),
                Some("ee"),
                Some("ff"),
                Some("gg"),
                Some("hh"),
            ]),
            &[0, 3, 6, 8], // [00,11,22], [33,44,55], [66,77]
        )?);

        let batch = RecordBatch::try_from_iter_with_nullable(vec![
            ("map1", map_array.clone(), true),
            ("map2", map_array.clone(), true),
        ])?;

        // test read after write
        let mut buf = vec![];
        write_batch(batch.num_rows(), batch.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_eq!(
            recover_named_batch(decoded_num_rows, &decoded_cols, batch.schema())?,
            batch
        );

        // test read after write sliced
        let sliced = batch.slice(1, 2);
        let mut buf = vec![];
        write_batch(sliced.num_rows(), sliced.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_eq!(
            recover_named_batch(decoded_num_rows, &decoded_cols, sliced.schema())?,
            sliced
        );
        Ok(())
    }

    #[test]
    fn test_write_and_read_batch_for_struct() -> Result<()> {
        let c1: ArrayRef = Arc::new(BooleanArray::from(vec![false, false, true, true]));
        let c2: ArrayRef = Arc::new(Int32Array::from(vec![42, 28, 19, 31]));
        let c3: ArrayRef = Arc::new(BooleanArray::from(vec![None, None, None, Some(true)]));
        let c4: ArrayRef = Arc::new(Int32Array::from(vec![None, None, None, Some(31)]));
        let struct_array: ArrayRef = Arc::new(StructArray::try_from(vec![
            ("c1", c1),
            ("c2", c2),
            ("c3", c3),
            ("c4", c4),
        ])?);

        let batch = RecordBatch::try_from_iter_with_nullable(vec![
            ("struct1", struct_array.clone(), true),
            ("struct2", struct_array.clone(), true),
        ])?;

        // test read after write
        let mut buf = vec![];
        write_batch(batch.num_rows(), batch.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_eq!(
            recover_named_batch(decoded_num_rows, &decoded_cols, batch.schema())?,
            batch
        );

        // test read after write sliced
        let sliced = batch.slice(1, 2);
        let mut buf = vec![];
        write_batch(sliced.num_rows(), sliced.columns(), &mut buf)?;
        let mut cursor = Cursor::new(buf);
        let (decoded_num_rows, decoded_cols) =
            read_batch(&mut cursor, &batch.schema())?.expect("non-empty batch");
        assert_eq!(
            recover_named_batch(decoded_num_rows, &decoded_cols, batch.schema())?,
            sliced
        );
        Ok(())
    }
}
