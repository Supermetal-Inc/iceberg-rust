// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The module contains the visitor for calculating NaN values in give arrow record batch.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float32Array, Float64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef};

use crate::Result;
use crate::arrow::{ArrowArrayAccessor, FieldMatchMode};
use crate::error::invalid_data;
use crate::spec::{
    ListType, MapType, NestedFieldRef, PrimitiveType, Schema, SchemaRef, SchemaWithPartnerVisitor,
    StructType, Type, VariantType, visit_struct_with_partner,
};

macro_rules! cast_and_update_cnt_map {
    ($t:ty, $col:ident, $self:ident, $field_id:ident) => {
        let nan_val_cnt = $col
            .as_any()
            .downcast_ref::<$t>()
            .unwrap()
            .iter()
            .filter(|value| value.map_or(false, |v| v.is_nan()))
            .count() as u64;

        match $self.nan_value_counts.entry($field_id) {
            Entry::Occupied(mut ele) => {
                let total_nan_val_cnt = ele.get() + nan_val_cnt;
                ele.insert(total_nan_val_cnt);
            }
            Entry::Vacant(v) => {
                v.insert(nan_val_cnt);
            }
        };
    };
}

macro_rules! count_float_nans {
    ($col:ident, $self:ident, $field_id:ident) => {
        match $col.data_type() {
            DataType::Float32 => {
                cast_and_update_cnt_map!(Float32Array, $col, $self, $field_id);
            }
            DataType::Float64 => {
                cast_and_update_cnt_map!(Float64Array, $col, $self, $field_id);
            }
            _ => {}
        }
    };
}

/// Visitor which counts and keeps track of NaN value counts in given record batch(s)
pub struct NanValueCountVisitor {
    /// Stores field ID to NaN value count mapping
    pub nan_value_counts: HashMap<i32, u64>,
    match_mode: FieldMatchMode,
    layout: LayoutCache,
}

enum LayoutCache {
    Uninitialized,
    Nested {
        iceberg_schema: SchemaRef,
    },
    Flat {
        iceberg_schema: SchemaRef,
        arrow_schema: ArrowSchemaRef,
        float_columns: Vec<FloatColumn>,
    },
}

enum FloatColumn {
    Float32 { index: usize, field_id: i32 },
    Float64 { index: usize, field_id: i32 },
}

impl LayoutCache {
    fn build(
        iceberg_schema: &SchemaRef,
        arrow_schema: &ArrowSchemaRef,
        match_mode: FieldMatchMode,
    ) -> Result<Self> {
        let fields = iceberg_schema.as_struct().fields();
        if fields.iter().any(|field| {
            !matches!(
                field.field_type.as_ref(),
                Type::Primitive(_) | Type::Variant(_)
            )
        }) {
            return Ok(Self::Nested {
                iceberg_schema: iceberg_schema.clone(),
            });
        }

        let mut float_columns = Vec::new();
        for field in fields {
            let (index, arrow_field) = arrow_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, arrow_field)| match_mode.match_field(arrow_field, field))
                .ok_or_else(|| invalid_data!("Field id {} not found in struct array", field.id))?;
            let field_id = field.id;
            match arrow_field.data_type() {
                DataType::Float32 => float_columns.push(FloatColumn::Float32 { index, field_id }),
                DataType::Float64 => float_columns.push(FloatColumn::Float64 { index, field_id }),
                _ => {}
            }
        }
        Ok(Self::Flat {
            iceberg_schema: iceberg_schema.clone(),
            arrow_schema: arrow_schema.clone(),
            float_columns,
        })
    }

    fn matches(&self, iceberg_schema: &SchemaRef, arrow_schema: &ArrowSchemaRef) -> bool {
        match self {
            Self::Uninitialized => false,
            Self::Nested {
                iceberg_schema: cached,
            } => Arc::ptr_eq(cached, iceberg_schema),
            Self::Flat {
                iceberg_schema: cached_iceberg,
                arrow_schema: cached_arrow,
                ..
            } => {
                Arc::ptr_eq(cached_iceberg, iceberg_schema)
                    && (Arc::ptr_eq(cached_arrow, arrow_schema)
                        || cached_arrow.fields() == arrow_schema.fields())
            }
        }
    }
}

impl SchemaWithPartnerVisitor<ArrayRef> for NanValueCountVisitor {
    type T = ();

    fn schema(
        &mut self,
        _schema: &Schema,
        _partner: &ArrayRef,
        _value: Self::T,
    ) -> Result<Self::T> {
        Ok(())
    }

    fn field(
        &mut self,
        _field: &NestedFieldRef,
        _partner: &ArrayRef,
        _value: Self::T,
    ) -> Result<Self::T> {
        Ok(())
    }

    fn r#struct(
        &mut self,
        _struct: &StructType,
        _partner: &ArrayRef,
        _results: Vec<Self::T>,
    ) -> Result<Self::T> {
        Ok(())
    }

    fn list(&mut self, _list: &ListType, _list_arr: &ArrayRef, _value: Self::T) -> Result<Self::T> {
        Ok(())
    }

    fn map(
        &mut self,
        _map: &MapType,
        _partner: &ArrayRef,
        _key_value: Self::T,
        _value: Self::T,
    ) -> Result<Self::T> {
        Ok(())
    }

    fn primitive(&mut self, _p: &PrimitiveType, _col: &ArrayRef) -> Result<Self::T> {
        Ok(())
    }

    fn variant(&mut self, _v: &VariantType, _col: &ArrayRef) -> Result<Self::T> {
        Ok(())
    }

    fn after_struct_field(&mut self, field: &NestedFieldRef, partner: &ArrayRef) -> Result<()> {
        let field_id = field.id;
        count_float_nans!(partner, self, field_id);
        Ok(())
    }

    fn after_list_element(&mut self, field: &NestedFieldRef, partner: &ArrayRef) -> Result<()> {
        let field_id = field.id;
        count_float_nans!(partner, self, field_id);
        Ok(())
    }

    fn after_map_key(&mut self, field: &NestedFieldRef, partner: &ArrayRef) -> Result<()> {
        let field_id = field.id;
        count_float_nans!(partner, self, field_id);
        Ok(())
    }

    fn after_map_value(&mut self, field: &NestedFieldRef, partner: &ArrayRef) -> Result<()> {
        let field_id = field.id;
        count_float_nans!(partner, self, field_id);
        Ok(())
    }
}

impl NanValueCountVisitor {
    /// Creates new instance of NanValueCountVisitor
    pub fn new() -> Self {
        Self::new_with_match_mode(FieldMatchMode::Id)
    }

    /// Creates new instance of NanValueCountVisitor with explicit match mode
    pub fn new_with_match_mode(match_mode: FieldMatchMode) -> Self {
        Self {
            nan_value_counts: HashMap::new(),
            match_mode,
            layout: LayoutCache::Uninitialized,
        }
    }

    /// Compute nan value counts in given schema and record batch
    pub fn compute(&mut self, schema: &SchemaRef, batch: &RecordBatch) -> Result<()> {
        let arrow_schema = batch.schema_ref();
        if !self.layout.matches(schema, arrow_schema) {
            self.layout = LayoutCache::build(schema, arrow_schema, self.match_mode)?;
        }
        if let LayoutCache::Flat { float_columns, .. } = &self.layout {
            for column in float_columns {
                match *column {
                    FloatColumn::Float32 { index, field_id } => {
                        let column = batch.column(index);
                        cast_and_update_cnt_map!(Float32Array, column, self, field_id);
                    }
                    FloatColumn::Float64 { index, field_id } => {
                        let column = batch.column(index);
                        cast_and_update_cnt_map!(Float64Array, column, self, field_id);
                    }
                }
            }
            return Ok(());
        }

        let arrow_arr_partner_accessor = ArrowArrayAccessor::new_with_match_mode(self.match_mode);

        let struct_arr = Arc::new(StructArray::from(batch.clone())) as ArrayRef;
        visit_struct_with_partner(
            schema.as_struct(),
            &struct_arr,
            self,
            &arrow_arr_partner_accessor,
        )?;

        Ok(())
    }
}

impl Default for NanValueCountVisitor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{Field, Schema as ArrowSchema};

    use super::*;
    use crate::arrow::arrow_schema_to_schema_auto_assign_ids;

    #[test]
    fn flat_nan_counts_follow_field_names_across_batch_layouts() -> Result<()> {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("left", DataType::Float64, true),
            Field::new("right", DataType::Float64, true),
        ]));
        let schema = Arc::new(arrow_schema_to_schema_auto_assign_ids(&arrow_schema)?);
        let left_id = schema.field_by_name("left").unwrap().id;
        let right_id = schema.field_by_name("right").unwrap().id;
        let batch = |left, right| {
            RecordBatch::try_new(arrow_schema.clone(), vec![
                Arc::new(Float64Array::from(left)),
                Arc::new(Float64Array::from(right)),
            ])
        };
        let first = batch(vec![Some(f64::NAN), None], vec![Some(0.0), None]).unwrap();
        let second = batch(vec![Some(0.0), None], vec![Some(f64::NAN), None]).unwrap();
        let reordered = first.project(&[1, 0]).unwrap();

        let mut visitor = NanValueCountVisitor::new_with_match_mode(FieldMatchMode::Name);
        visitor.compute(&schema, &first)?;
        visitor.compute(&schema, &second)?;
        visitor.compute(&schema, &reordered)?;

        assert_eq!(
            visitor.nan_value_counts,
            HashMap::from([(left_id, 2), (right_id, 1),])
        );
        Ok(())
    }
}
