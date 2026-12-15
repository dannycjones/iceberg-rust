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

use std::borrow::Cow;
use std::fmt::{self, Debug, Formatter};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, RecordBatch, StructArray, make_array};
use arrow_buffer::NullBuffer;
use arrow_cast::cast;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};

use crate::arrow::schema::{schema_to_arrow_schema, try_get_field_id_from_metadata};
use crate::error::{Result, invalid_data};
use crate::spec::Schema as IcebergSchema;
use crate::{Error, ErrorKind};

/// Help to project specific field from `RecordBatch`` according to the fields id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordBatchProjector {
    // A vector of vectors, where each inner vector represents the index path to access a specific field in a nested structure.
    // E.g. [[0], [1, 2]] means the first field is accessed directly from the first column,
    // while the second field is accessed from the second column and then from its third subcolumn (second column must be a struct column).
    field_indices: Vec<Vec<usize>>,
    // The schema reference after projection. This schema is derived from the original schema based on the given field IDs.
    projected_schema: SchemaRef,
    // For each projected field, the fields on its path in the original schema, root first.
    field_paths: Vec<Vec<PathField>>,
    resolved_field_indices: ResolvedFieldIndices,
}

/// A field on the path to a projected field, as a record batch's columns are matched against it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PathField {
    name: String,
    id: Option<i32>,
}

/// `field_indices` resolved against the fields of the last record batch projected.
#[derive(Default)]
struct ResolvedFieldIndices(Mutex<Option<ResolvedFor>>);

struct ResolvedFor {
    // Held so that the addresses `is_for` compares cannot be reused while they are cached.
    fields: Fields,
    field_indices: Arc<[Vec<usize>]>,
}

impl ResolvedFor {
    /// Whether `fields` are the very fields this was resolved for.
    fn is_for(&self, fields: &Fields) -> bool {
        std::ptr::eq::<[FieldRef]>(&*self.fields, &**fields)
            || (self.fields.len() == fields.len()
                && self
                    .fields
                    .iter()
                    .zip(fields.iter())
                    .all(|(cached, field)| Arc::ptr_eq(cached, field)))
    }
}

impl Clone for ResolvedFieldIndices {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl Debug for ResolvedFieldIndices {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedFieldIndices")
            .finish_non_exhaustive()
    }
}

// The cache does not change what a projector projects.
impl PartialEq for ResolvedFieldIndices {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ResolvedFieldIndices {}

impl RecordBatchProjector {
    /// Init ArrowFieldProjector
    ///
    /// This function will iterate through the field and fetch the field from the original schema according to the field ids.
    /// The function to fetch the field id from the field is provided by `field_id_fetch_func`, return None if the field need to be skipped.
    /// This function will iterate through the nested fields if the field is a struct, `searchable_field_func` can be used to control whether
    /// iterate into the nested fields.
    pub(crate) fn new<F1, F2>(
        original_schema: SchemaRef,
        field_ids: &[i32],
        field_id_fetch_func: F1,
        searchable_field_func: F2,
    ) -> Result<Self>
    where
        F1: Fn(&Field) -> Result<Option<i64>>,
        F2: Fn(&Field) -> bool,
    {
        let mut field_indices = Vec::with_capacity(field_ids.len());
        let mut field_paths = Vec::with_capacity(field_ids.len());
        let mut fields = Vec::with_capacity(field_ids.len());
        for &id in field_ids {
            let mut field_index = vec![];
            let field = Self::fetch_field_index(
                original_schema.fields(),
                &mut field_index,
                id as i64,
                &field_id_fetch_func,
                &searchable_field_func,
            )?
            .ok_or_else(|| {
                Error::new(ErrorKind::Unexpected, "Field not found")
                    .with_context("field_id", id.to_string())
            })?;
            fields.push(field.clone());
            field_paths.push(Self::path_fields(original_schema.fields(), &field_index)?);
            field_indices.push(field_index);
        }
        let delete_arrow_schema = Arc::new(Schema::new(fields));
        Ok(Self {
            field_indices,
            projected_schema: delete_arrow_schema,
            field_paths,
            resolved_field_indices: ResolvedFieldIndices::default(),
        })
    }

    fn path_fields(mut fields: &Fields, field_index: &[usize]) -> Result<Vec<PathField>> {
        let mut path = Vec::with_capacity(field_index.len());
        for &pos in field_index.iter().rev() {
            let field = &fields[pos];
            path.push(PathField {
                name: field.name().clone(),
                id: try_get_field_id_from_metadata(field)?,
            });
            if let DataType::Struct(children) = field.data_type() {
                fields = children;
            }
        }
        Ok(path)
    }

    /// Create RecordBatchProjector using Iceberg schema.
    ///
    /// This constructor converts the Iceberg schema to Arrow schema with field ID metadata,
    /// then uses the standard field ID lookup for projection.
    ///
    /// # Arguments
    /// * `iceberg_schema` - The Iceberg schema for field ID mapping  
    /// * `target_field_ids` - The field IDs to project
    pub fn from_iceberg_schema(
        iceberg_schema: Arc<IcebergSchema>,
        target_field_ids: &[i32],
    ) -> Result<Self> {
        let arrow_schema_with_ids = Arc::new(schema_to_arrow_schema(&iceberg_schema)?);

        let field_id_fetch_func = |field: &Field| -> Result<Option<i64>> {
            Ok(try_get_field_id_from_metadata(field)?.map(|id| id as i64))
        };

        let searchable_field_func = |_field: &Field| -> bool { true };

        Self::new(
            arrow_schema_with_ids,
            target_field_ids,
            field_id_fetch_func,
            searchable_field_func,
        )
    }

    fn fetch_field_index<F1, F2>(
        fields: &Fields,
        index_vec: &mut Vec<usize>,
        target_field_id: i64,
        field_id_fetch_func: &F1,
        searchable_field_func: &F2,
    ) -> Result<Option<FieldRef>>
    where
        F1: Fn(&Field) -> Result<Option<i64>>,
        F2: Fn(&Field) -> bool,
    {
        for (pos, field) in fields.iter().enumerate() {
            let id = field_id_fetch_func(field)?;
            if let Some(id) = id
                && target_field_id == id
            {
                index_vec.push(pos);
                return Ok(Some(field.clone()));
            }
            if let DataType::Struct(inner) = field.data_type()
                && searchable_field_func(field)
                && let Some(res) = Self::fetch_field_index(
                    inner,
                    index_vec,
                    target_field_id,
                    field_id_fetch_func,
                    searchable_field_func,
                )?
            {
                index_vec.push(pos);
                return Ok(Some(res));
            }
        }
        Ok(None)
    }

    /// Return the reference of projected schema
    pub(crate) fn projected_schema_ref(&self) -> &SchemaRef {
        &self.projected_schema
    }

    /// Do projection with record batch
    ///
    /// Each field on the way to a projected field is found among its siblings in the batch by
    /// field id, or by name where none of the siblings carries a field id. So the batch may order
    /// its columns differently from the projector's schema, leave out columns that are not
    /// projected, or carry extra ones.
    pub(crate) fn project_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        RecordBatch::try_new(
            self.projected_schema.clone(),
            self.project_batch_columns(&batch)?,
        )
        .map_err(|err| invalid_data!("{err}"))
    }

    /// Projects the columns of `batch`, found as in [`Self::project_batch`].
    pub(crate) fn project_batch_columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let field_indices = self.resolved_field_indices(batch.schema_ref().fields())?;
        self.project_columns_at(batch.columns(), &field_indices)
    }

    /// Do projection with columns
    ///
    /// `batch` holds the columns of a record batch laid out as the schema this projector was
    /// built from.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::DataInvalid`] if a projected column is missing from `batch`, or a
    /// column on the way to it is not a struct.
    pub fn project_column(&self, batch: &[ArrayRef]) -> Result<Vec<ArrayRef>> {
        self.project_columns_at(batch, &self.field_indices)
    }

    fn project_columns_at(
        &self,
        batch: &[ArrayRef],
        field_indices: &[Vec<usize>],
    ) -> Result<Vec<ArrayRef>> {
        let mut columns = Vec::with_capacity(field_indices.len());
        for (projected, (index_vec, field)) in field_indices
            .iter()
            .zip(self.projected_schema.fields())
            .enumerate()
        {
            let column = self.get_column_by_field_index(batch, index_vec, projected)?;
            let column = match (column.data_type(), field.data_type()) {
                (DataType::LargeBinary, DataType::Binary) => cast(&column, &DataType::Binary)
                    .map_err(|err| {
                        invalid_data!("Failed to cast column {} to Binary", field.name())
                            .with_source(err)
                    })?,
                _ => column,
            };
            columns.push(column);
        }
        Ok(columns)
    }

    fn get_column_by_field_index(
        &self,
        batch: &[ArrayRef],
        field_index: &[usize],
        projected: usize,
    ) -> Result<ArrayRef> {
        let mut rev_iterator = field_index.iter().rev();
        let mut array = self.column_at(batch, *rev_iterator.next().unwrap(), projected)?;
        let mut ancestor_nulls = None;
        for (depth, idx) in rev_iterator.enumerate() {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| self.not_a_struct(projected, depth, array.data_type()))?;
            ancestor_nulls = NullBuffer::union(ancestor_nulls.as_ref(), struct_array.nulls());
            array = self.column_at(struct_array.columns(), *idx, projected)?;
        }
        let Some(ancestor_nulls) = ancestor_nulls else {
            // Iceberg leaf types handled here have logical_nulls() == nulls(), so no null
            // materialization is needed when no ancestor contributes nulls.
            return Ok(Arc::clone(array));
        };
        let null_buffer = NullBuffer::union(Some(&ancestor_nulls), array.logical_nulls().as_ref());
        Ok(make_array(
            array.to_data().into_builder().nulls(null_buffer).build()?,
        ))
    }

    fn column_at<'a>(
        &self,
        columns: &'a [ArrayRef],
        idx: usize,
        projected: usize,
    ) -> Result<&'a ArrayRef> {
        columns.get(idx).ok_or_else(|| {
            invalid_data!(
                "Cannot project field {}: column index {idx} is out of bounds for length {}",
                self.field_name(projected),
                columns.len()
            )
        })
    }

    fn resolved_field_indices(&self, fields: &Fields) -> Result<Arc<[Vec<usize>]>> {
        if let Ok(cache) = self.resolved_field_indices.0.lock()
            && let Some(resolved) = cache.as_ref()
            && resolved.is_for(fields)
        {
            return Ok(Arc::clone(&resolved.field_indices));
        }
        let field_ids = Self::field_ids(fields)?;
        let field_indices: Arc<[Vec<usize>]> = (0..self.field_indices.len())
            .map(|projected| self.resolve_field_index(fields, &field_ids, projected))
            .collect::<Result<_>>()?;
        if let Ok(mut cache) = self.resolved_field_indices.0.lock() {
            *cache = Some(ResolvedFor {
                fields: fields.clone(),
                field_indices: Arc::clone(&field_indices),
            });
        }
        Ok(field_indices)
    }

    fn field_ids(fields: &Fields) -> Result<Vec<Option<i32>>> {
        fields
            .iter()
            .map(|field| {
                try_get_field_id_from_metadata(field)
                    .map_err(|err| err.with_context("column", field.name()))
            })
            .collect()
    }

    /// Finds the path, in the same leaf-first order as `field_indices`, to projected field
    /// `projected` in a batch with `batch_fields`, whose field ids are `batch_field_ids`.
    fn resolve_field_index(
        &self,
        batch_fields: &Fields,
        batch_field_ids: &[Option<i32>],
        projected: usize,
    ) -> Result<Vec<usize>> {
        let path = &self.field_paths[projected];
        let mut resolved = Vec::with_capacity(path.len());
        let mut fields = batch_fields;
        let mut field_ids = Cow::Borrowed(batch_field_ids);
        for depth in 0..path.len() {
            let idx = self.find_column(fields, &field_ids, projected, depth)?;
            resolved.push(idx);
            if depth + 1 < path.len() {
                let DataType::Struct(children) = fields[idx].data_type() else {
                    return Err(self.not_a_struct(projected, depth, fields[idx].data_type()));
                };
                fields = children;
                field_ids = Cow::Owned(Self::field_ids(children)?);
            }
        }
        resolved.reverse();
        Ok(resolved)
    }

    /// Finds the field at `depth` on the path to projected field `projected` among `fields`, by
    /// field id if any of `fields` carries one, by name otherwise.
    fn find_column(
        &self,
        fields: &Fields,
        field_ids: &[Option<i32>],
        projected: usize,
        depth: usize,
    ) -> Result<usize> {
        let expected = &self.field_paths[projected][depth];
        let by_id = expected
            .id
            .filter(|_| field_ids.iter().any(Option::is_some));
        let mut matches = (0..fields.len()).filter(|&idx| match by_id {
            Some(id) => field_ids[idx] == Some(id),
            None => *fields[idx].name() == expected.name,
        });
        let columns = match matches.next() {
            None => "no column".to_string(),
            Some(idx) => match matches.count() {
                0 => return Ok(idx),
                others => format!("{} columns", others + 1),
            },
        };
        let level = self.field_path(projected, depth);
        let found = match by_id {
            Some(id) => format!("{columns} with field id {id} for {level}"),
            None => format!("{columns} named {level}"),
        };
        Err(invalid_data!(
            "Cannot project field {}: the record batch has {found}",
            self.field_name(projected)
        ))
    }

    fn not_a_struct(&self, projected: usize, depth: usize, data_type: &DataType) -> Error {
        invalid_data!(
            "Cannot project field {}: expected {} to be a struct column, got {data_type}",
            self.field_name(projected),
            self.field_path(projected, depth)
        )
    }

    /// The dotted name of projected field `projected`.
    fn field_name(&self, projected: usize) -> String {
        self.field_path(projected, self.field_paths[projected].len() - 1)
    }

    /// The dotted name of the field at `depth` on the path to projected field `projected`.
    fn field_path(&self, projected: usize, depth: usize) -> String {
        self.field_paths[projected][..=depth]
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>()
            .join(".")
    }
}

#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, StringArray, StructArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field, Fields, Schema};
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    use crate::arrow::record_batch_projector::RecordBatchProjector;
    use crate::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, StructType, Type};
    use crate::{Error, ErrorKind};

    fn nested_projector() -> (RecordBatchProjector, Field, Field) {
        let leaf_field = Field::new("leaf", DataType::Int32, true);
        let inner_field = Field::new(
            "inner",
            DataType::Struct(Fields::from(vec![leaf_field.clone()])),
            true,
        );
        let outer_field = Field::new(
            "outer",
            DataType::Struct(Fields::from(vec![inner_field.clone()])),
            true,
        );
        let schema = Arc::new(Schema::new(vec![outer_field]));
        let field_id_fetch_func = |field: &Field| -> crate::Result<Option<i64>> {
            match field.name().as_str() {
                "outer" => Ok(Some(1)),
                "inner" => Ok(Some(2)),
                "leaf" => Ok(Some(3)),
                _ => Ok(None),
            }
        };
        let projector =
            RecordBatchProjector::new(schema, &[3], field_id_fetch_func, |_| true).unwrap();
        (projector, inner_field, leaf_field)
    }

    #[test]
    fn test_record_batch_projector_nested_level() {
        let inner_fields = vec![
            Field::new("inner_field1", DataType::Int32, false),
            Field::new("inner_field2", DataType::Utf8, false),
        ];
        let fields = vec![
            Field::new("field1", DataType::Int32, false),
            Field::new(
                "field2",
                DataType::Struct(Fields::from(inner_fields.clone())),
                false,
            ),
        ];
        let schema = Arc::new(Schema::new(fields));

        let field_id_fetch_func = |field: &Field| match field.name().as_str() {
            "field1" => Ok(Some(1)),
            "field2" => Ok(Some(2)),
            "inner_field1" => Ok(Some(3)),
            "inner_field2" => Ok(Some(4)),
            _ => Err(Error::new(ErrorKind::Unexpected, "Field id not found")),
        };
        let projector =
            RecordBatchProjector::new(schema.clone(), &[1, 3], field_id_fetch_func, |_| true)
                .unwrap();

        assert_eq!(projector.field_indices.len(), 2);
        assert_eq!(projector.field_indices[0], vec![0]);
        assert_eq!(projector.field_indices[1], vec![0, 1]);

        let int_array = Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef;
        let inner_int_array = Arc::new(Int32Array::from(vec![4, 5, 6])) as ArrayRef;
        let inner_string_array = Arc::new(StringArray::from(vec!["x", "y", "z"])) as ArrayRef;
        let struct_array = Arc::new(StructArray::from(vec![
            (
                Arc::new(inner_fields[0].clone()),
                inner_int_array as ArrayRef,
            ),
            (
                Arc::new(inner_fields[1].clone()),
                inner_string_array as ArrayRef,
            ),
        ])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![int_array, struct_array]).unwrap();

        let projected_batch = projector.project_batch(batch).unwrap();
        assert_eq!(projected_batch.num_columns(), 2);
        let projected_int_array = projected_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let projected_inner_int_array = projected_batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        assert_eq!(projected_int_array.values(), &[1, 2, 3]);
        assert_eq!(projected_inner_int_array.values(), &[4, 5, 6]);
    }

    #[test]
    fn test_record_batch_projector_top_level_nullable_column() {
        let iceberg_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[1]).unwrap();
        let input = Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])) as ArrayRef;

        let projected = projector
            .project_column(std::slice::from_ref(&input))
            .unwrap();
        assert!(Arc::ptr_eq(&projected[0], &input));
        let projected_array = projected[0].as_any().downcast_ref::<Int32Array>().unwrap();

        assert_eq!(projected_array.value(0), 10);
        assert_eq!(projected_array.null_count(), 1);
        assert!(projected_array.is_null(1));
        assert_eq!(projected_array.value(2), 30);
    }

    #[test]
    fn test_record_batch_projector_nested_nullable_leaf_without_parent_nulls() {
        let (projector, inner_field, leaf_field) = nested_projector();
        let leaf = Arc::new(Int32Array::from(vec![Some(10), None, Some(30)])) as ArrayRef;
        let inner = Arc::new(StructArray::new(
            Fields::from(vec![leaf_field]),
            vec![leaf.clone()],
            None,
        )) as ArrayRef;
        let outer = Arc::new(StructArray::new(
            Fields::from(vec![inner_field]),
            vec![inner],
            None,
        )) as ArrayRef;

        let projected = projector.project_column(&[outer]).unwrap();
        assert!(Arc::ptr_eq(&projected[0], &leaf));
    }

    #[test]
    fn test_record_batch_projector_nested_all_valid_slice_reuses_leaf() {
        let (projector, inner_field, leaf_field) = nested_projector();
        let leaf = Arc::new(Int32Array::from(vec![Some(0), Some(10), None, Some(30)])) as ArrayRef;
        let inner = Arc::new(StructArray::new(
            Fields::from(vec![leaf_field]),
            vec![leaf],
            None,
        )) as ArrayRef;
        let outer = StructArray::new(
            Fields::from(vec![inner_field]),
            vec![inner],
            Some(NullBuffer::from(vec![false, true, true, true])),
        )
        .slice(1, 3);
        assert_eq!(outer.null_count(), 0);
        assert!(outer.nulls().is_some());

        let sliced_inner = outer
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let sliced_leaf = sliced_inner.column(0).clone();
        let projected = projector
            .project_column(&[Arc::new(outer) as ArrayRef])
            .unwrap();
        assert!(Arc::ptr_eq(&projected[0], &sliced_leaf));
    }

    #[test]
    fn test_record_batch_projector_propagates_nested_parent_nulls() {
        let (projector, inner_field, leaf_field) = nested_projector();
        let leaf = Arc::new(Int32Array::from(vec![Some(10), Some(20), Some(30), None])) as ArrayRef;
        let inner = Arc::new(StructArray::new(
            Fields::from(vec![leaf_field]),
            vec![leaf],
            Some(NullBuffer::from(vec![true, true, false, true])),
        )) as ArrayRef;
        let outer = Arc::new(StructArray::new(
            Fields::from(vec![inner_field]),
            vec![inner],
            Some(NullBuffer::from(vec![true, false, true, true])),
        )) as ArrayRef;

        let projected = projector.project_column(&[outer]).unwrap();
        assert_eq!(
            projected[0].as_ref(),
            &Int32Array::from(vec![Some(10), None, None, None])
        );
    }

    #[test]
    fn test_field_not_found() {
        let inner_fields = vec![
            Field::new("inner_field1", DataType::Int32, false),
            Field::new("inner_field2", DataType::Utf8, false),
        ];

        let fields = vec![
            Field::new("field1", DataType::Int32, false),
            Field::new(
                "field2",
                DataType::Struct(Fields::from(inner_fields.clone())),
                false,
            ),
        ];
        let schema = Arc::new(Schema::new(fields));

        let field_id_fetch_func = |field: &Field| match field.name().as_str() {
            "field1" => Ok(Some(1)),
            "field2" => Ok(Some(2)),
            "inner_field1" => Ok(Some(3)),
            "inner_field2" => Ok(Some(4)),
            _ => Err(Error::new(ErrorKind::Unexpected, "Field id not found")),
        };
        let projector =
            RecordBatchProjector::new(schema.clone(), &[1, 5], field_id_fetch_func, |_| true);

        assert!(projector.is_err());
    }

    #[test]
    fn test_field_not_reachable() {
        let inner_fields = vec![
            Field::new("inner_field1", DataType::Int32, false),
            Field::new("inner_field2", DataType::Utf8, false),
        ];

        let fields = vec![
            Field::new("field1", DataType::Int32, false),
            Field::new(
                "field2",
                DataType::Struct(Fields::from(inner_fields.clone())),
                false,
            ),
        ];
        let schema = Arc::new(Schema::new(fields));

        let field_id_fetch_func = |field: &Field| match field.name().as_str() {
            "field1" => Ok(Some(1)),
            "field2" => Ok(Some(2)),
            "inner_field1" => Ok(Some(3)),
            "inner_field2" => Ok(Some(4)),
            _ => Err(Error::new(ErrorKind::Unexpected, "Field id not found")),
        };
        let projector =
            RecordBatchProjector::new(schema.clone(), &[3], field_id_fetch_func, |_| false);
        assert!(projector.is_err());

        let projector =
            RecordBatchProjector::new(schema.clone(), &[3], field_id_fetch_func, |_| true);
        assert!(projector.is_ok());
    }

    #[test]
    fn test_from_iceberg_schema() {
        let iceberg_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "age", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();

        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[1, 3]).unwrap();

        assert_eq!(projector.field_indices.len(), 2);
        assert_eq!(projector.projected_schema_ref().fields().len(), 2);
        assert_eq!(projector.projected_schema_ref().field(0).name(), "id");
        assert_eq!(projector.projected_schema_ref().field(1).name(), "age");
    }

    fn with_id(field: Field, id: i32) -> Field {
        field.with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    }

    /// Projects `s.b` and `c` from `id: int, s: struct<a: int, b: int>, c: int`.
    fn struct_and_column_projector() -> RecordBatchProjector {
        let int = || Type::Primitive(PrimitiveType::Int);
        let iceberg_schema = IcebergSchema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", int()).into(),
                NestedField::required(
                    2,
                    "s",
                    Type::Struct(StructType::new(vec![
                        NestedField::required(3, "a", int()).into(),
                        NestedField::required(4, "b", int()).into(),
                    ])),
                )
                .into(),
                NestedField::required(5, "c", int()).into(),
            ])
            .build()
            .unwrap();
        RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[4, 5]).unwrap()
    }

    #[rstest::rstest]
    #[case::by_field_id(true)]
    #[case::by_name(false)]
    fn test_project_batch_finds_reordered_columns_among_extra_ones(#[case] with_ids: bool) {
        let projector = struct_and_column_projector();
        let field = |name: &str, data_type: DataType, id: i32| {
            let field = Field::new(name, data_type, false);
            if with_ids { with_id(field, id) } else { field }
        };
        let struct_fields = Fields::from(vec![
            field("b", DataType::Int32, 4),
            field("x", DataType::Int32, 98),
            field("a", DataType::Int32, 3),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                field("extra", DataType::Utf8, 99),
                field("c", DataType::Int32, 5),
                field("s", DataType::Struct(struct_fields.clone()), 2),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int32Array::from(vec![50, 51])),
                Arc::new(StructArray::new(
                    struct_fields,
                    vec![
                        Arc::new(Int32Array::from(vec![40, 41])),
                        Arc::new(Int32Array::from(vec![980, 981])),
                        Arc::new(Int32Array::from(vec![30, 31])),
                    ],
                    None,
                )),
            ],
        )
        .unwrap();

        let projected = projector.project_batch(batch).unwrap();

        let expected = RecordBatch::try_new(projector.projected_schema_ref().clone(), vec![
            Arc::new(Int32Array::from(vec![40, 41])),
            Arc::new(Int32Array::from(vec![50, 51])),
        ])
        .unwrap();
        assert_eq!(projected, expected);
    }

    #[rstest::rstest]
    #[case::missing_column(
        vec![
            with_id(Field::new("id", DataType::Int32, false), 1),
            with_id(Field::new("s", DataType::Struct(Fields::from(vec![
                with_id(Field::new("a", DataType::Int32, false), 3),
                with_id(Field::new("b", DataType::Int32, false), 4),
            ])), false), 2),
        ],
        "DataInvalid => Cannot project field c: the record batch has no column with field id 5 for c"
    )]
    #[case::missing_column_by_name(
        vec![
            Field::new("s", DataType::Struct(Fields::from(vec![
                Field::new("b", DataType::Int32, false),
            ])), false),
        ],
        "DataInvalid => Cannot project field c: the record batch has no column named c"
    )]
    #[case::missing_struct(
        vec![
            with_id(Field::new("id", DataType::Int32, false), 1),
            with_id(Field::new("c", DataType::Int32, false), 5),
        ],
        "DataInvalid => Cannot project field s.b: the record batch has no column with field id 2 for s"
    )]
    #[case::struct_missing_child(
        vec![
            with_id(Field::new("s", DataType::Struct(Fields::from(vec![
                with_id(Field::new("a", DataType::Int32, false), 3),
            ])), false), 2),
            with_id(Field::new("c", DataType::Int32, false), 5),
        ],
        "DataInvalid => Cannot project field s.b: the record batch has no column with field id 4 for s.b"
    )]
    #[case::not_a_struct(
        vec![
            with_id(Field::new("s", DataType::Int32, false), 2),
            with_id(Field::new("c", DataType::Int32, false), 5),
        ],
        "DataInvalid => Cannot project field s.b: expected s to be a struct column, got Int32"
    )]
    #[case::same_name_other_field_id(
        vec![
            with_id(Field::new("s", DataType::Struct(Fields::from(vec![
                with_id(Field::new("b", DataType::Int32, false), 4),
            ])), false), 2),
            with_id(Field::new("c", DataType::Int32, false), 9),
        ],
        "DataInvalid => Cannot project field c: the record batch has no column with field id 5 for c"
    )]
    #[case::column_without_field_id_among_ones_with(
        vec![
            with_id(Field::new("s", DataType::Struct(Fields::from(vec![
                with_id(Field::new("b", DataType::Int32, false), 4),
            ])), false), 2),
            Field::new("c", DataType::Int32, false),
        ],
        "DataInvalid => Cannot project field c: the record batch has no column with field id 5 for c"
    )]
    #[case::duplicate_field_id(
        vec![
            with_id(Field::new("s", DataType::Struct(Fields::from(vec![
                with_id(Field::new("b", DataType::Int32, false), 4),
            ])), false), 2),
            with_id(Field::new("c", DataType::Int32, false), 5),
            with_id(Field::new("d", DataType::Int32, false), 5),
        ],
        "DataInvalid => Cannot project field c: the record batch has 2 columns with field id 5 for c"
    )]
    #[case::duplicate_name(
        vec![
            Field::new("s", DataType::Struct(Fields::from(vec![
                Field::new("b", DataType::Int32, false),
                Field::new("b", DataType::Int32, false),
            ])), false),
            Field::new("c", DataType::Int32, false),
        ],
        "DataInvalid => Cannot project field s.b: the record batch has 2 columns named s.b"
    )]
    #[case::malformed_field_id(
        vec![
            with_id(Field::new("s", DataType::Struct(Fields::from(vec![
                with_id(Field::new("b", DataType::Int32, false), 4),
            ])), false), 2),
            with_id(Field::new("c", DataType::Int32, false), 5),
            Field::new("junk", DataType::Int32, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                "x".to_string(),
            )])),
        ],
        "DataInvalid, context: { value: x, column: junk } => Failed to parse field id, source: \
         invalid digit found in string"
    )]
    fn test_project_batch_errors(#[case] fields: Vec<Field>, #[case] expected: &str) {
        let projector = struct_and_column_projector();
        let batch = RecordBatch::new_empty(Arc::new(Schema::new(fields)));

        let err = projector.project_batch(batch).unwrap_err();

        assert_eq!(err.to_string(), expected);
    }

    #[test]
    fn test_project_batch_resolves_each_batch_schema() {
        let iceberg_schema = IcebergSchema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
                NestedField::required(2, "b", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(iceberg_schema), &[1]).unwrap();
        let batch = |names: [&str; 2], values: [i32; 2]| {
            let fields = names.map(|name| Field::new(name, DataType::Int32, false));
            RecordBatch::try_new(
                Arc::new(Schema::new(fields.to_vec())),
                values
                    .map(|value| Arc::new(Int32Array::from(vec![value])) as ArrayRef)
                    .to_vec(),
            )
            .unwrap()
        };
        let in_order = batch(["a", "b"], [1, 2]);
        let reordered = batch(["b", "a"], [2, 1]);

        let projected = [&in_order, &reordered, &in_order]
            .map(|batch| projector.project_batch_columns(batch).unwrap());

        let expected = vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef];
        assert_eq!(projected, [expected.clone(), expected.clone(), expected]);
    }

    #[rstest::rstest]
    #[case::short_batch(
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(StructArray::from(vec![
                (
                    Arc::new(Field::new("a", DataType::Int32, false)),
                    Arc::new(Int32Array::from(vec![3])) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("b", DataType::Int32, false)),
                    Arc::new(Int32Array::from(vec![4])) as ArrayRef,
                ),
            ])) as ArrayRef,
        ],
        "DataInvalid => Cannot project field c: column index 2 is out of bounds for length 2"
    )]
    #[case::short_struct(
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("a", DataType::Int32, false)),
                Arc::new(Int32Array::from(vec![3])) as ArrayRef,
            )])) as ArrayRef,
            Arc::new(Int32Array::from(vec![5])) as ArrayRef,
        ],
        "DataInvalid => Cannot project field s.b: column index 1 is out of bounds for length 1"
    )]
    #[case::not_a_struct(
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            Arc::new(Int32Array::from(vec![5])) as ArrayRef,
        ],
        "DataInvalid => Cannot project field s.b: expected s to be a struct column, got Int32"
    )]
    fn test_project_column_errors(#[case] columns: Vec<ArrayRef>, #[case] expected: &str) {
        let projector = struct_and_column_projector();

        let err = projector.project_column(&columns).unwrap_err();

        assert_eq!(err.to_string(), expected);
    }
}
