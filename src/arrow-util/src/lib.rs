// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use arrow::array::{ArrayRef, make_array};
use arrow::buffer::NullBuffer;
use arrow::error::ArrowError;

pub mod builder;
pub mod reader;

/// Merge the provided null buffer with the existing array's null buffer, if any.
///
/// Panics if the array's type cannot carry a null buffer. Use
/// [`try_mask_nulls`] for arrays from an untrusted source.
pub fn mask_nulls(column: &ArrayRef, null_mask: Option<&NullBuffer>) -> ArrayRef {
    try_mask_nulls(column, null_mask).expect("changed only null mask")
}

/// Like [`mask_nulls`], but returns an error for an array whose type cannot
/// carry a null buffer, such as `Null`.
pub fn try_mask_nulls(
    column: &ArrayRef,
    null_mask: Option<&NullBuffer>,
) -> Result<ArrayRef, ArrowError> {
    if null_mask.is_none() {
        Ok(Arc::clone(column))
    } else {
        let nulls = NullBuffer::union(null_mask, column.nulls());
        let data = column.to_data().into_builder().nulls(nulls).build()?;
        Ok(make_array(data))
    }
}
