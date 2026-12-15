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

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::{StreamExt, stream};
use ordered_float::OrderedFloat;
use uuid::Uuid;

use crate::error::{Result, invalid_data};
use crate::spec::{
    DataContentType, DataFile, DataFileFormat, Datum, FormatVersion, MAIN_BRANCH,
    ManifestContentType, ManifestEntry, ManifestFile, ManifestListWriter, ManifestWriter,
    ManifestWriterBuilder, Operation, PartitionSpecRef, PrimitiveLiteral, PrimitiveType, Schema,
    SchemaRef, Snapshot, SnapshotReference, SnapshotRetention, SnapshotSummaryCollector, Struct,
    StructType, Summary, TableProperties, set_iceberg_version, update_snapshot_summaries,
};
use crate::table::Table;
use crate::transaction::validate::SnapshotValidator;
use crate::transaction::{ActionCommit, ENTRIES_PER_YIELD, MANIFEST_READ_CONCURRENCY};
use crate::{Error, ErrorKind, TableRequirement, TableUpdate, metadata_columns};

/// A trait that defines how different table operations produce new snapshots.
///
/// `SnapshotProduceOperation` is used by [`SnapshotProducer`] to customize snapshot creation
/// based on the type of operation being performed (e.g., `Append`, `Overwrite`, `Delete`, etc.).
/// Each operation type implements this trait to specify:
/// - Which operation type to record in the snapshot summary
/// - Which existing manifest files should be included in the new snapshot
/// - Which manifest entries should be marked as deleted
///
/// # When it accomplishes
///
/// This trait is used during the snapshot creation process in [`SnapshotProducer::commit()`]:
///
/// 1. **Operation Type Recording**: The `operation()` method determines which operation type
///    (e.g., `Operation::Append`, `Operation::Overwrite`) is recorded in the snapshot summary.
///    This metadata helps track what kind of change was made to the table.
///
/// 2. **Manifest File Selection**: The `existing_manifest()` method determines which existing
///    manifest files from the current snapshot should be carried forward to the new snapshot.
///    For example:
///    - An `Append` operation typically includes all existing manifests plus new ones
///    - An `Overwrite` operation might exclude manifests for partitions being overwritten
///
/// 3. **Delete Entry Processing**: The `delete_entries()` method specifies which manifest
///    entries should be marked as deleted in the new snapshot.
pub(crate) trait SnapshotProduceOperation: Send + Sync + SnapshotValidator {
    /// Returns the operation type that will be recorded in the snapshot summary.
    ///
    /// This determines what kind of operation is being performed (e.g., `Append`, `Overwrite`),
    /// which is stored in the snapshot metadata for tracking and auditing purposes.
    fn operation(&self) -> Operation;

    /// Returns whether the snapshot summary resets the table totals. Defaults to every
    /// overwrite; an operation that overwrites only some files returns `false`.
    fn truncate_full_table(&self) -> bool {
        self.operation() == Operation::Overwrite
    }

    /// Returns manifest entries that should be marked as deleted in the new snapshot.
    fn delete_entries(
        &self,
        snapshot_produce: &SnapshotProducer,
    ) -> impl Future<Output = Result<Vec<ManifestEntry>>> + Send;

    /// Returns existing manifest files that should be included in the new snapshot.
    ///
    /// This method determines which manifest files from the current snapshot should be
    /// carried forward to the new snapshot. The selection depends on the operation type:
    ///
    /// - **Append operations**: Typically include all existing manifests
    /// - **Overwrite operations**: May exclude manifests for partitions being overwritten
    /// - **Delete operations**: May exclude manifests for partitions being deleted
    fn existing_manifest(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
    ) -> impl Future<Output = Result<Vec<ManifestFile>>> + Send;
}

/// Checks that `files` are position or equality delete files, and that equality delete files
/// name their equality fields. `label` describes the files in error messages.
pub(crate) fn validate_delete_files(files: &[DataFile], label: &str) -> Result<()> {
    for file in files {
        match file.content_type() {
            DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {}
            DataContentType::Data => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "{label} file {} has content type Data; use add_data_files",
                        file.file_path()
                    ),
                ));
            }
        }
        if file.content_type() == DataContentType::EqualityDeletes
            && file.equality_ids().is_none_or(|ids| ids.is_empty())
        {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("equality delete {} missing equality_ids", file.file_path()),
            ));
        }
    }
    Ok(())
}

/// Checks that a delete file can be added to a table of `format_version`: v1 has no delete
/// files, v2 position deletes cannot be deletion vectors, and v3 position deletes must be.
fn validate_delete_file_format(file: &DataFile, format_version: FormatVersion) -> Result<()> {
    if format_version == FormatVersion::V1 {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            "delete files are not supported in V1",
        ));
    }
    if file.content_type() != DataContentType::PositionDeletes {
        return Ok(());
    }
    let is_dv = file.file_format() == DataFileFormat::Puffin;
    match (format_version, is_dv) {
        (FormatVersion::V2, true) => Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "V2 forbids deletion vectors for position deletes: {}",
                file.file_path()
            ),
        )),
        (FormatVersion::V3, false) => Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "V3 requires deletion vectors for position deletes: {}",
                file.file_path()
            ),
        )),
        _ => Ok(()),
    }
}

/// Identifies the manifest entries of the files a commit removes.
///
/// Data files and delete files are identified by path, except that a Puffin file can hold the
/// deletion vectors of several data files. A removed delete file that carries a content offset
/// is matched by path and offset, and one that carries a referenced data file by path and
/// referenced data file, as Java's `DeleteFileSet` does. One that carries neither matches every
/// live entry at its path, so it is rejected by [`Self::check_unambiguous`] when that is more
/// than one.
pub(crate) struct RemovedFiles<'a> {
    data_paths: HashSet<&'a str>,
    delete_paths: HashSet<&'a str>,
    delete_offsets: HashSet<(&'a str, i64)>,
    delete_references: HashSet<(&'a str, &'a str)>,
}

impl<'a> RemovedFiles<'a> {
    fn new(data_files: &'a [DataFile], delete_files: &'a [DataFile]) -> Self {
        let mut removed = Self {
            data_paths: data_files.iter().map(|f| f.file_path()).collect(),
            delete_paths: HashSet::new(),
            delete_offsets: HashSet::new(),
            delete_references: HashSet::new(),
        };
        for file in delete_files {
            let path = file.file_path();
            if let Some(offset) = file.content_offset {
                removed.delete_offsets.insert((path, offset));
            } else if let Some(reference) = file.referenced_data_file.as_deref() {
                removed.delete_references.insert((path, reference));
            } else {
                removed.delete_paths.insert(path);
            }
        }
        removed
    }

    /// Whether `entry` is one of the removed files. Does not look at the entry's status.
    pub(crate) fn contains(&self, entry: &ManifestEntry) -> bool {
        let file = entry.data_file();
        let path = file.file_path();
        match file.content_type() {
            DataContentType::Data => self.data_paths.contains(path),
            DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                self.delete_paths.contains(path)
                    || file
                        .content_offset
                        .is_some_and(|offset| self.delete_offsets.contains(&(path, offset)))
                    || file
                        .referenced_data_file
                        .as_deref()
                        .is_some_and(|reference| {
                            self.delete_references.contains(&(path, reference))
                        })
            }
        }
    }

    /// Fails when a removed delete file identified only by path matched more than one of the
    /// live `entries`, for example a Puffin file holding several deletion vectors: removing all
    /// of them would drop deletes for data files the caller did not mean to touch.
    pub(crate) fn check_unambiguous(&self, entries: &[ManifestEntry]) -> Result<()> {
        let mut matches: HashMap<&str, usize> = HashMap::new();
        for entry in entries {
            let file = entry.data_file();
            if file.content_type() != DataContentType::Data
                && self.delete_paths.contains(file.file_path())
            {
                *matches.entry(file.file_path()).or_default() += 1;
            }
        }
        match matches.into_iter().find(|(_, count)| *count > 1) {
            Some((path, count)) => Err(invalid_data!(
                "Removing delete file {path} is ambiguous: it holds {count} live delete files; \
                 identify the one to remove by content offset or referenced data file"
            )),
            None => Ok(()),
        }
    }
}

/// Fits `file`'s bounds to `schema`, because a manifest encodes each bound with the type its
/// schema declares. It promotes a bound of an older type along Iceberg's type promotions and
/// drops a bound it cannot promote, such as a long bound for a column that is still an int.
/// It also drops a bound whose column is outside both the schema and the reserved metadata
/// columns.
///
/// Position delete files bound the reserved `file_path` and `pos` columns, which no table
/// schema holds. Readers scope a position delete to one data file through equal `file_path`
/// bounds and apply it to its whole partition otherwise.
fn fit_bounds_to_schema(file: &mut DataFile, schema: &Schema) {
    for bounds in [&mut file.lower_bounds, &mut file.upper_bounds] {
        *bounds = std::mem::take(bounds)
            .into_iter()
            .filter_map(|(field_id, bound)| {
                let field = schema
                    .field_by_id(field_id)
                    .or_else(|| metadata_columns::get_metadata_field(field_id).ok())?;
                promote_bound(bound, field.field_type.as_primitive_type()?)
                    .map(|bound| (field_id, bound))
            })
            .collect();
    }
}

/// Returns `bound` as a value of `target`: unchanged when it already is one, promoted when
/// `target` is a type promotion of its type (int to long, float to double, date to timestamp
/// or timestamp_ns, a wider decimal of the same scale) and the value is representable in it,
/// and `None` otherwise.
fn promote_bound(bound: Datum, target: &PrimitiveType) -> Option<Datum> {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    let literal = match (bound.data_type(), bound.literal(), target) {
        (source, _, target) if source == target => return Some(bound),
        (PrimitiveType::Int, PrimitiveLiteral::Int(value), PrimitiveType::Long) => {
            PrimitiveLiteral::Long(i64::from(*value))
        }
        (PrimitiveType::Float, PrimitiveLiteral::Float(value), PrimitiveType::Double) => {
            PrimitiveLiteral::Double(OrderedFloat(f64::from(value.0)))
        }
        // Dates promote to timestamps without a time zone only. A date outside the
        // timestamp's range cannot be represented, and the bound is dropped.
        (PrimitiveType::Date, PrimitiveLiteral::Int(days), PrimitiveType::Timestamp) => {
            PrimitiveLiteral::Long(i64::from(*days).checked_mul(MICROS_PER_DAY)?)
        }
        (PrimitiveType::Date, PrimitiveLiteral::Int(days), PrimitiveType::TimestampNs) => {
            PrimitiveLiteral::Long(i64::from(*days).checked_mul(MICROS_PER_DAY * 1_000)?)
        }
        (
            PrimitiveType::Decimal {
                precision: source_precision,
                scale: source_scale,
            },
            literal,
            PrimitiveType::Decimal { precision, scale },
        ) if source_scale == scale && source_precision <= precision => literal.clone(),
        _ => return None,
    };
    Some(Datum::new(target.clone(), literal))
}

pub(crate) struct DefaultManifestProcess;

impl ManifestProcess for DefaultManifestProcess {
    fn process_manifests(
        &self,
        _snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile> {
        manifests
    }
}

pub(crate) trait ManifestProcess: Send + Sync {
    fn process_manifests(
        &self,
        snapshot_produce: &SnapshotProducer<'_>,
        manifests: Vec<ManifestFile>,
    ) -> Vec<ManifestFile>;
}

/// Opens the manifest files of one commit, also from spawned tasks.
#[derive(Clone)]
pub(super) struct ManifestWriters {
    table: Table,
    snapshot_id: i64,
    commit_uuid: Uuid,
    /// Numbers the manifest files. Clones share it, so no two open the same path.
    counter: Arc<AtomicU64>,
}

impl ManifestWriters {
    fn manifest_path(&self, number: u64) -> Result<String> {
        Ok(format!(
            "{}/{}-m{number}.{}",
            self.table.metadata().metadata_location()?,
            self.commit_uuid,
            DataFileFormat::Avro
        ))
    }

    pub(super) fn new_manifest_writer(
        &self,
        content: ManifestContentType,
        schema: SchemaRef,
        partition_spec: PartitionSpecRef,
    ) -> Result<ManifestWriter> {
        let path = self.manifest_path(self.counter.fetch_add(1, Ordering::Relaxed))?;
        let output_file = self.table.file_io().new_output(path)?;
        let partition_spec = partition_spec.as_ref().clone();

        let builder = if let Some(em) = self.table.encryption_manager() {
            ManifestWriterBuilder::new_from_encrypted(
                em.encrypt(output_file),
                Some(self.snapshot_id),
                schema,
                partition_spec,
            )?
        } else {
            ManifestWriterBuilder::new(output_file, Some(self.snapshot_id), schema, partition_spec)
        };

        match self.table.metadata().format_version() {
            FormatVersion::V1 => Ok(builder.build_v1()),
            FormatVersion::V2 => match content {
                ManifestContentType::Data => Ok(builder.build_v2_data()),
                ManifestContentType::Deletes => Ok(builder.build_v2_deletes()),
            },
            FormatVersion::V3 => match content {
                ManifestContentType::Data => Ok(builder.build_v3_data()),
                ManifestContentType::Deletes => Ok(builder.build_v3_deletes()),
            },
        }
    }

    /// Deletes every manifest file opened so far. No clone may still be writing.
    pub(super) async fn delete_manifests(&self) -> Result<()> {
        let paths = (0..self.counter.load(Ordering::Relaxed))
            .map(|number| self.manifest_path(number))
            .collect::<Result<Vec<_>>>()?;
        self.table
            .file_io()
            .delete_stream(stream::iter(paths))
            .await
    }
}

pub(crate) struct SnapshotProducer<'a> {
    pub(crate) table: &'a Table,
    pub(super) manifest_writers: ManifestWriters,
    snapshot_properties: HashMap<String, String>,
    added_data_files: Vec<DataFile>,
    added_delete_files: Vec<DataFile>,
    /// Data files this commit removes from the table.
    pub(crate) deleted_data_files: Vec<DataFile>,
    /// Delete files this commit removes from the table.
    pub(crate) deleted_delete_files: Vec<DataFile>,
}

impl<'a> SnapshotProducer<'a> {
    pub(crate) fn new(
        table: &'a Table,
        commit_uuid: Uuid,
        snapshot_properties: HashMap<String, String>,
        added_data_files: Vec<DataFile>,
        added_delete_files: Vec<DataFile>,
        deleted_data_files: Vec<DataFile>,
        deleted_delete_files: Vec<DataFile>,
    ) -> Self {
        Self {
            table,
            manifest_writers: ManifestWriters {
                table: table.clone(),
                snapshot_id: Self::generate_unique_snapshot_id(table),
                commit_uuid,
                counter: Arc::new(AtomicU64::new(0)),
            },
            snapshot_properties,
            added_data_files,
            added_delete_files,
            deleted_data_files,
            deleted_delete_files,
        }
    }

    pub(crate) fn validate_added_data_files(&self) -> Result<()> {
        for data_file in &self.added_data_files {
            if data_file.content_type() != DataContentType::Data {
                return Err(invalid_data!(
                    "Only data content type is allowed for added data files"
                ));
            }
        }
        self.validate_added_file_partitions(&self.added_data_files)
    }

    pub(crate) fn validate_added_delete_files(&self) -> Result<()> {
        validate_delete_files(&self.added_delete_files, "added")?;
        let metadata = self.table.metadata();
        for delete_file in &self.added_delete_files {
            validate_delete_file_format(delete_file, metadata.format_version())?;
            // A delete file is written under the partition spec of the data it deletes from,
            // which need not be the default spec.
            let partition_spec = self.partition_spec(delete_file.partition_spec_id)?;
            let schema = self.partition_schema(partition_spec, delete_file.partition());
            Self::validate_partition_value(
                delete_file.partition(),
                &partition_spec.partition_type(&schema)?,
            )?;
        }
        Ok(())
    }

    /// The files this commit removes, for matching against manifest entries.
    pub(crate) fn removed_files(&self) -> RemovedFiles<'_> {
        RemovedFiles::new(&self.deleted_data_files, &self.deleted_delete_files)
    }

    fn validate_added_file_partitions(&self, added_files: &[DataFile]) -> Result<()> {
        for data_file in added_files {
            // Check if the data file partition spec id matches the table default partition spec id.
            if self.table.metadata().default_partition_spec_id() != data_file.partition_spec_id {
                return Err(invalid_data!(
                    "Data file partition spec id does not match table default partition spec id"
                ));
            }
            Self::validate_partition_value(
                data_file.partition(),
                self.table.metadata().default_partition_type(),
            )?;
        }

        Ok(())
    }

    pub(crate) async fn validate_duplicate_files(&self) -> Result<()> {
        let Some(current_snapshot) = self.table.metadata().current_snapshot() else {
            return Ok(());
        };

        let new_files: HashSet<String> = self
            .added_data_files
            .iter()
            .chain(&self.added_delete_files)
            .map(|df| df.file_path.clone())
            .collect();
        if new_files.is_empty() {
            return Ok(());
        }

        let runtime = self.table.runtime();
        let manifest_list = self
            .table
            .manifest_list_reader(current_snapshot)
            .load()
            .await?;

        let new_files = Arc::new(new_files);
        let manifests = manifest_list
            .consume_entries()
            .into_iter()
            .filter(ManifestFile::may_have_live_files)
            .collect::<Vec<_>>();
        let mut searches = stream::iter(manifests)
            .map(|manifest| {
                let reader = self.table.manifest_reader();
                let new_files = new_files.clone();
                runtime
                    .io()
                    .spawn(async move {
                        let entries = reader.read_entries(&manifest).await?;
                        for (i, entry) in entries.enumerate() {
                            let entry = entry?;
                            if entry.is_alive() && new_files.contains(entry.file_path()) {
                                return Ok(Some(entry.data_file.file_path));
                            }
                            if (i + 1).is_multiple_of(ENTRIES_PER_YIELD) {
                                tokio::task::yield_now().await;
                            }
                        }
                        Ok::<_, Error>(None)
                    })
                    .abort_on_drop()
            })
            .buffer_unordered(MANIFEST_READ_CONCURRENCY);

        while let Some(result) = searches.next().await {
            if let Some(path) = result?? {
                return Err(invalid_data!(
                    "Cannot add files that are already referenced by table, files: {path}"
                ));
            }
        }

        Ok(())
    }

    fn generate_unique_snapshot_id(table: &Table) -> i64 {
        let generate_random_id = || -> i64 {
            let (lhs, rhs) = Uuid::new_v4().as_u64_pair();
            let snapshot_id = (lhs ^ rhs) as i64;
            if snapshot_id < 0 {
                -snapshot_id
            } else {
                snapshot_id
            }
        };
        let mut snapshot_id = generate_random_id();

        while table
            .metadata()
            .snapshots()
            .any(|s| s.snapshot_id() == snapshot_id)
        {
            snapshot_id = generate_random_id();
        }
        snapshot_id
    }

    /// Returns a writer for the next manifest file of this commit, written under the given
    /// schema and partition spec.
    pub(crate) fn new_manifest_writer(
        &self,
        content: ManifestContentType,
        schema: SchemaRef,
        partition_spec: PartitionSpecRef,
    ) -> Result<ManifestWriter> {
        self.manifest_writers
            .new_manifest_writer(content, schema, partition_spec)
    }

    // Check if the partition value is compatible with the partition type.
    fn validate_partition_value(
        partition_value: &Struct,
        partition_type: &StructType,
    ) -> Result<()> {
        if partition_value.fields().len() != partition_type.fields().len() {
            return Err(invalid_data!(
                "Partition value is not compatible with partition type"
            ));
        }

        for (value, field) in partition_value.fields().iter().zip(partition_type.fields()) {
            let field = field.field_type.as_primitive_type().ok_or_else(|| {
                Error::new(
                    ErrorKind::Unexpected,
                    "Partition field should only be primitive type.",
                )
            })?;
            if let Some(value) = value
                && !field.compatible(&value.as_primitive_literal().unwrap())
            {
                return Err(invalid_data!(
                    "Partition value is not compatible partition type"
                ));
            }
        }
        Ok(())
    }

    /// The table's partition spec with id `spec_id`.
    fn partition_spec(&self, spec_id: i32) -> Result<&PartitionSpecRef> {
        self.table
            .metadata()
            .partition_spec_by_id(spec_id)
            .ok_or_else(|| invalid_data!("Unknown partition spec id {spec_id}"))
    }

    /// Returns the schema that types the partition values of a file written under
    /// `partition_spec`: the current schema when the values fit it, otherwise the newest
    /// schema they fit, or the current schema when none does. A file keeps the partition
    /// values it was written with, while the spec's source columns may since have been
    /// dropped or promoted, such as from int to long.
    pub(crate) fn partition_schema(
        &self,
        partition_spec: &PartitionSpecRef,
        partition: &Struct,
    ) -> SchemaRef {
        let metadata = self.table.metadata();
        let fits = |schema: &SchemaRef| {
            partition_spec
                .fields()
                .iter()
                .all(|field| schema.field_by_id(field.source_id).is_some())
                && partition_spec
                    .partition_type(schema)
                    .is_ok_and(|partition_type| {
                        Self::validate_partition_value(partition, &partition_type).is_ok()
                    })
        };
        let current_schema = metadata.current_schema();
        if fits(current_schema) {
            return current_schema.clone();
        }
        metadata
            .schemas_iter()
            .filter(|schema| fits(schema))
            .max_by_key(|schema| schema.schema_id())
            .unwrap_or(current_schema)
            .clone()
    }

    /// Groups `files` by the partition spec and schema to write them under, as
    /// `(spec, schema, files)`.
    fn group_by_partition_schema<T>(
        &self,
        files: impl IntoIterator<Item = T>,
        data_file: impl Fn(&T) -> &DataFile,
    ) -> Result<Vec<(PartitionSpecRef, SchemaRef, Vec<T>)>> {
        let mut groups: Vec<(PartitionSpecRef, SchemaRef, Vec<T>)> = Vec::new();
        for file in files {
            let partition_spec = self.partition_spec(data_file(&file).partition_spec_id)?;
            let schema = self.partition_schema(partition_spec, data_file(&file).partition());
            match groups.iter_mut().find(|(spec, group_schema, _)| {
                spec.spec_id() == partition_spec.spec_id()
                    && group_schema.schema_id() == schema.schema_id()
            }) {
                Some((_, _, group)) => group.push(file),
                None => groups.push((partition_spec.clone(), schema, vec![file])),
            }
        }
        Ok(groups)
    }

    // Write manifest files for added data or delete files, one per partition spec and schema,
    // and return the ManifestFiles for ManifestList.
    async fn write_added_manifests(
        &mut self,
        content_type: ManifestContentType,
    ) -> Result<Vec<ManifestFile>> {
        let added_data_files = match content_type {
            ManifestContentType::Data => std::mem::take(&mut self.added_data_files),
            ManifestContentType::Deletes => std::mem::take(&mut self.added_delete_files),
        };
        if added_data_files.is_empty() {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added data files found when write an added manifest file",
            ));
        }

        let snapshot_id = self.manifest_writers.snapshot_id;
        let format_version = self.table.metadata().format_version();
        let mut manifests = Vec::new();
        for (partition_spec, schema, files) in
            self.group_by_partition_schema(added_data_files, |file| file)?
        {
            let mut writer =
                self.new_manifest_writer(content_type, schema.clone(), partition_spec)?;
            for mut data_file in files {
                fit_bounds_to_schema(&mut data_file, &schema);
                let builder = ManifestEntry::builder()
                    .status(crate::spec::ManifestStatus::Added)
                    .data_file(data_file);
                let entry = if format_version == FormatVersion::V1 {
                    builder.snapshot_id(snapshot_id).build()
                } else {
                    // For format version > 1, we set the snapshot id at the inherited time to avoid rewrite the manifest file when
                    // commit failed.
                    builder.build()
                };
                writer.add_entry(entry)?;
            }
            manifests.push(writer.write_manifest_file().await?);
        }
        Ok(manifests)
    }

    // Write manifest files for the entries this commit marks as deleted, one per partition
    // spec, schema and content type, and return the ManifestFiles for ManifestList.
    async fn write_deleted_manifests(
        &self,
        deleted_entries: Vec<ManifestEntry>,
    ) -> Result<Vec<ManifestFile>> {
        let mut deleted_manifests = Vec::new();
        for (partition_spec, schema, entries) in
            self.group_by_partition_schema(deleted_entries, |entry| entry.data_file())?
        {
            let mut data_manifest_writer: Option<ManifestWriter> = None;
            let mut delete_manifest_writer: Option<ManifestWriter> = None;
            for mut entry in entries {
                fit_bounds_to_schema(&mut entry.data_file, &schema);
                let (writer, content) = match entry.data_file().content_type() {
                    DataContentType::Data => (&mut data_manifest_writer, ManifestContentType::Data),
                    DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                        (&mut delete_manifest_writer, ManifestContentType::Deletes)
                    }
                };
                if writer.is_none() {
                    *writer = Some(self.new_manifest_writer(
                        content,
                        schema.clone(),
                        partition_spec.clone(),
                    )?);
                }
                if let Some(writer) = writer {
                    writer.add_delete_entry(entry)?;
                }
            }

            for writer in [data_manifest_writer, delete_manifest_writer]
                .into_iter()
                .flatten()
            {
                deleted_manifests.push(writer.write_manifest_file().await?);
            }
        }

        Ok(deleted_manifests)
    }

    /// Creates new manifests for data files added or removed,
    /// and collects all of the manifests to be included in the new snapshot as [ManifestFile] entries.
    async fn produce_manifests<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        &mut self,
        snapshot_produce_operation: &OP,
        manifest_process: &MP,
        deleted_entries: Vec<ManifestEntry>,
    ) -> Result<Vec<ManifestFile>> {
        // Assert current snapshot producer contains new content to add to new snapshot.
        //
        // TODO: Allowing snapshot property setup with no added data files is a workaround.
        // We should clean it up after all necessary actions are supported.
        // For details, please refer to https://github.com/apache/iceberg-rust/issues/1548
        if self.added_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.deleted_data_files.is_empty()
            && self.deleted_delete_files.is_empty()
            && self.snapshot_properties.is_empty()
        {
            return Err(Error::new(
                ErrorKind::PreconditionFailed,
                "No added or deleted files or added snapshot properties found when write a manifest file",
            ));
        }

        let existing_manifests = snapshot_produce_operation.existing_manifest(self).await?;
        let mut manifest_files = existing_manifests;

        // Process added entries.
        if !self.added_data_files.is_empty() {
            let added_manifests = self
                .write_added_manifests(ManifestContentType::Data)
                .await?;
            manifest_files.extend(added_manifests);
        }
        if !self.added_delete_files.is_empty() {
            let added_manifests = self
                .write_added_manifests(ManifestContentType::Deletes)
                .await?;
            manifest_files.extend(added_manifests);
        }

        // Process deleted entries.
        manifest_files.extend(self.write_deleted_manifests(deleted_entries).await?);

        let manifest_files = manifest_process.process_manifests(self, manifest_files);
        Ok(manifest_files)
    }

    // Returns a `Summary` of the current snapshot
    fn summary<OP: SnapshotProduceOperation>(
        &self,
        snapshot_produce_operation: &OP,
        deleted_entries: &[ManifestEntry],
    ) -> Result<Summary> {
        let mut summary_collector = SnapshotSummaryCollector::default();
        let table_metadata = self.table.metadata_ref();

        let partition_summary_limit = if let Some(limit) = table_metadata
            .properties()
            .get(TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT)
        {
            if let Ok(limit) = limit.parse::<u64>() {
                limit
            } else {
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
            }
        } else {
            TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT
        };

        summary_collector.set_partition_summary_limit(partition_summary_limit);

        // Each file is counted under the partition spec it was written with, typed by the
        // schema its partition values fit.
        for data_file in self.added_data_files.iter().chain(&self.added_delete_files) {
            let partition_spec = self.partition_spec(data_file.partition_spec_id)?;
            summary_collector.add_file(
                data_file,
                self.partition_schema(partition_spec, data_file.partition()),
                partition_spec.clone(),
            );
        }
        for entry in deleted_entries {
            let data_file = entry.data_file();
            let partition_spec = self.partition_spec(data_file.partition_spec_id)?;
            summary_collector.remove_file(
                data_file,
                self.partition_schema(partition_spec, data_file.partition()),
                partition_spec.clone(),
            );
        }

        let previous_snapshot = table_metadata.current_snapshot();

        // User-supplied snapshot properties are applied first, then the computed
        // metrics overwrite any colliding keys. This matches iceberg-java
        // (`SnapshotProducer.summary`), where computed `added-*`/`total-*` values
        // are written after user properties so a user cannot shadow them with a
        // bad (or merely wrong) value that would corrupt the snapshot summary.
        let mut additional_properties = self.snapshot_properties.clone();
        additional_properties.extend(summary_collector.build());

        let summary = Summary {
            operation: snapshot_produce_operation.operation(),
            additional_properties,
        };

        let mut summary = update_snapshot_summaries(
            summary,
            previous_snapshot.map(|s| s.summary()),
            snapshot_produce_operation.truncate_full_table(),
        )?;
        set_iceberg_version(&mut summary.additional_properties);
        Ok(summary)
    }

    fn generate_manifest_list_file_path(&self, attempt: i64) -> Result<String> {
        Ok(format!(
            "{}/snap-{}-{}-{}.{}",
            self.table.metadata().metadata_location()?,
            self.manifest_writers.snapshot_id,
            attempt,
            self.manifest_writers.commit_uuid,
            DataFileFormat::Avro
        ))
    }

    /// Finished building the action and return the [`ActionCommit`] to the transaction.
    pub(crate) async fn commit<OP: SnapshotProduceOperation, MP: ManifestProcess>(
        mut self,
        snapshot_produce_operation: OP,
        process: MP,
    ) -> Result<ActionCommit> {
        // Validate to avoid conflicts
        snapshot_produce_operation
            .validate(self.table, self.table.metadata().current_snapshot_id())
            .await?;

        let deleted_entries = snapshot_produce_operation.delete_entries(&self).await?;

        // Calling self.summary() before self.produce_manifests() is important because self.added_data_files
        // will be set to an empty vec after self.produce_manifests() returns, resulting in an empty summary
        // being generated.
        let summary = self
            .summary(&snapshot_produce_operation, &deleted_entries)
            .map_err(|err| {
                Error::new(ErrorKind::Unexpected, "Failed to create snapshot summary.")
                    .with_source(err)
            })?;

        let new_manifests = self
            .produce_manifests(&snapshot_produce_operation, &process, deleted_entries)
            .await?;

        self.commit_manifests(new_manifests, summary).await
    }

    /// Writes the manifest list of a snapshot that holds exactly `manifests` and returns the
    /// [`ActionCommit`] that adds it.
    pub(super) async fn commit_manifests(
        self,
        manifests: Vec<ManifestFile>,
        summary: Summary,
    ) -> Result<ActionCommit> {
        let snapshot_id = self.manifest_writers.snapshot_id;
        let manifest_list_path = self.generate_manifest_list_file_path(0)?;
        let next_seq_num = self.table.metadata().next_sequence_number();
        let first_row_id = self.table.metadata().next_row_id();

        let raw_output = self
            .table
            .file_io()
            .new_output(manifest_list_path.clone())?;

        let (writer, encrypted_output) = match self.table.encryption_manager() {
            Some(em) => {
                let encrypted_output = em.encrypt(raw_output);
                (
                    encrypted_output.writer().await?,
                    Some((em.clone(), encrypted_output)),
                )
            }
            None => (raw_output.writer().await?, None),
        };

        let parent_snapshot_id = self.table.metadata().current_snapshot_id();
        let mut manifest_list_writer = match self.table.metadata().format_version() {
            FormatVersion::V1 => ManifestListWriter::v1(writer, snapshot_id, parent_snapshot_id),
            FormatVersion::V2 => {
                ManifestListWriter::v2(writer, snapshot_id, parent_snapshot_id, next_seq_num)
            }
            FormatVersion::V3 => ManifestListWriter::v3(
                writer,
                snapshot_id,
                parent_snapshot_id,
                next_seq_num,
                Some(first_row_id),
            ),
        };

        manifest_list_writer.add_manifests(manifests.into_iter())?;
        let writer_next_row_id = manifest_list_writer.next_row_id();
        let file_metadata = manifest_list_writer.close().await?;
        let encryption_key_id = match encrypted_output {
            Some((em, encrypted_output)) => Some(
                em.encrypt_manifest_list_key_metadata(
                    &encrypted_output.key_metadata_with_saved_file_metadata(&file_metadata),
                )
                .await?,
            ),
            None => None,
        };

        let commit_ts = chrono::Utc::now().timestamp_millis();
        let new_snapshot = Snapshot::builder()
            .with_manifest_list(manifest_list_path)
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(self.table.metadata().current_snapshot_id())
            .with_sequence_number(next_seq_num)
            .with_summary(summary)
            .with_schema_id(self.table.metadata().current_schema_id())
            .with_encryption_key_id(encryption_key_id)
            .with_timestamp_ms(commit_ts);

        let new_snapshot = if let Some(writer_next_row_id) = writer_next_row_id {
            let assigned_rows = writer_next_row_id - self.table.metadata().next_row_id();
            new_snapshot
                .with_row_range(first_row_id, assigned_rows)
                .build()
        } else {
            new_snapshot.build()
        };

        let encryption_key_updates: Vec<TableUpdate> = self
            .table
            .encryption_manager()
            .map(|em| {
                em.with_encryption_keys(|keys| {
                    keys.values()
                        .filter(|k| self.table.metadata().encryption_key(k.key_id()).is_none())
                        .map(|k| TableUpdate::AddEncryptionKey {
                            encryption_key: k.clone(),
                        })
                        .collect()
                })
            })
            .unwrap_or_default();

        let updates = [encryption_key_updates, vec![
            TableUpdate::AddSnapshot {
                snapshot: new_snapshot,
            },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_string(),
                reference: SnapshotReference::new(
                    snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            },
        ]]
        .concat();

        let requirements = vec![
            TableRequirement::UuidMatch {
                uuid: self.table.metadata().uuid(),
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: self.table.metadata().current_snapshot_id(),
            },
        ];

        Ok(ActionCommit::new(updates, requirements))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use uuid::Uuid;

    use super::*;
    use crate::TableIdent;
    use crate::io::FileIO;
    use crate::spec::{
        DataFileBuilder, Literal, Manifest, ManifestStatus, NestedField, PartitionSpec,
        PrimitiveType, Schema, SortOrder, TableMetadataBuilder, Transform, Type,
        UnboundPartitionField, UnboundPartitionSpec,
    };
    use crate::test_utils::test_runtime;
    use crate::transaction::tests::make_v2_minimal_table;

    struct TestOperation;

    impl SnapshotValidator for TestOperation {}

    impl SnapshotProduceOperation for TestOperation {
        fn operation(&self) -> Operation {
            Operation::Delete
        }

        async fn delete_entries(&self, _: &SnapshotProducer<'_>) -> Result<Vec<ManifestEntry>> {
            Ok(vec![])
        }

        async fn existing_manifest(&self, _: &SnapshotProducer<'_>) -> Result<Vec<ManifestFile>> {
            Ok(vec![])
        }
    }

    fn file(
        path: &str,
        content: DataContentType,
        spec_id: i32,
        partition: Vec<Option<Literal>>,
        record_count: u64,
    ) -> DataFile {
        DataFileBuilder::default()
            .content(content)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(record_count)
            .partition_spec_id(spec_id)
            .partition(Struct::from_iter(partition))
            .build()
            .unwrap()
    }

    fn deleted_entry(data_file: DataFile) -> ManifestEntry {
        ManifestEntry::builder()
            .status(ManifestStatus::Deleted)
            .snapshot_id(1)
            .sequence_number(1)
            .file_sequence_number(1)
            .data_file(data_file)
            .build()
    }

    #[test]
    fn test_summary_counts_added_delete_files_and_deleted_entries() {
        let table = make_v2_minimal_table();
        let partition = || vec![Some(Literal::long(1))];
        let added_data = file("added.parquet", DataContentType::Data, 0, partition(), 10);
        let added_delete = file(
            "added-deletes.parquet",
            DataContentType::PositionDeletes,
            0,
            partition(),
            5,
        );
        let deleted = file("deleted.parquet", DataContentType::Data, 0, partition(), 7);

        let producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![added_data],
            vec![added_delete],
            vec![deleted.clone()],
            vec![],
        );
        let summary = producer
            .summary(&TestOperation, &[deleted_entry(deleted)])
            .unwrap();
        let properties = &summary.additional_properties;

        assert_eq!(properties.get("added-data-files").unwrap(), "1");
        assert_eq!(properties.get("added-delete-files").unwrap(), "1");
        assert_eq!(properties.get("added-position-deletes").unwrap(), "5");
        assert_eq!(properties.get("deleted-data-files").unwrap(), "1");
        assert_eq!(properties.get("deleted-records").unwrap(), "7");
    }

    #[test]
    fn test_summary_counts_deleted_entries_under_their_own_spec() {
        // The default spec gains a field after the file was written under spec 0, so the
        // removed file's partition has fewer values than the default spec has fields.
        let base = make_v2_minimal_table();
        let metadata = TableMetadataBuilder::new_from_metadata(base.metadata().clone(), None)
            .add_partition_spec(
                UnboundPartitionSpec::builder()
                    .add_partition_fields([
                        UnboundPartitionField::builder()
                            .source_ids(vec![1])
                            .name("x")
                            .transform(Transform::Identity)
                            .build()
                            .unwrap(),
                        UnboundPartitionField::builder()
                            .source_ids(vec![2])
                            .name("y")
                            .transform(Transform::Identity)
                            .build()
                            .unwrap(),
                    ])
                    .unwrap()
                    .build(),
            )
            .unwrap()
            .set_default_partition_spec(TableMetadataBuilder::LAST_ADDED)
            .unwrap()
            .set_properties(HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_ne!(metadata.default_partition_spec_id(), 0);
        let table = base.with_metadata(Arc::new(metadata));

        let deleted = file(
            "old-spec.parquet",
            DataContentType::Data,
            0,
            vec![Some(Literal::long(1))],
            7,
        );
        let producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![deleted.clone()],
            vec![],
        );
        let summary = producer
            .summary(&TestOperation, &[deleted_entry(deleted)])
            .unwrap();
        let properties = &summary.additional_properties;

        assert_eq!(properties.get("deleted-records").unwrap(), "7");
        assert!(properties.contains_key("partitions.x=1"), "{properties:?}");
    }

    #[tokio::test]
    async fn test_deleted_entries_under_spec_with_dropped_source_column() {
        // Spec 0 partitions by `x`; the table then becomes unpartitioned and drops `x`, so
        // the current schema can no longer type spec 0's partition values.
        let base = make_v2_minimal_table();
        let current_schema = base.metadata().current_schema();
        let without_x = Schema::builder()
            .with_schema_id(current_schema.schema_id() + 1)
            .with_fields(
                current_schema
                    .as_struct()
                    .fields()
                    .iter()
                    .filter(|field| field.name != "x")
                    .cloned()
                    .collect::<Vec<_>>(),
            )
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new_from_metadata(base.metadata().clone(), None)
            .add_partition_spec(UnboundPartitionSpec::builder().build())
            .unwrap()
            .set_default_partition_spec(TableMetadataBuilder::LAST_ADDED)
            .unwrap()
            .add_current_schema(without_x)
            .unwrap()
            .set_properties(HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert!(metadata.current_schema().field_by_name("x").is_none());
        let table = base.with_metadata(Arc::new(metadata));

        let deleted = file(
            "old-spec.parquet",
            DataContentType::Data,
            0,
            vec![Some(Literal::long(1))],
            7,
        );
        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![deleted.clone()],
            vec![],
        );
        let summary = producer
            .summary(&TestOperation, &[deleted_entry(deleted.clone())])
            .unwrap();
        assert!(
            summary.additional_properties.contains_key("partitions.x=1"),
            "{:?}",
            summary.additional_properties
        );

        let manifests = producer
            .produce_manifests(&TestOperation, &DefaultManifestProcess, vec![
                deleted_entry(deleted),
            ])
            .await
            .unwrap();
        assert_eq!(manifests.len(), 1);
        let manifest = table.manifest_reader().read(&manifests[0]).await.unwrap();
        assert!(manifest.metadata().schema().field_by_name("x").is_some());
        assert_eq!(manifest.metadata().partition_spec().spec_id(), 0);
    }

    #[tokio::test]
    async fn test_partition_values_from_before_a_type_promotion() {
        // Files are written while `x` is an int, then `x` is promoted to long.
        let int_schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let spec = UnboundPartitionSpec::builder()
            .add_partition_fields([UnboundPartitionField::builder()
                .source_ids(vec![1])
                .name("x")
                .transform(Transform::Identity)
                .build()
                .unwrap()])
            .unwrap()
            .build();
        let metadata = TableMetadataBuilder::new(
            int_schema,
            spec,
            SortOrder::unsorted_order(),
            "s3://bucket/test/location".to_string(),
            FormatVersion::V2,
            HashMap::from([(
                TableProperties::PROPERTY_WRITE_PARTITION_SUMMARY_LIMIT.to_string(),
                "10".to_string(),
            )]),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let long_schema = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![
                NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new_from_metadata(metadata, None)
            .add_current_schema(long_schema)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let table = Table::builder()
            .metadata(metadata)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap();

        let old_file = file(
            "old.parquet",
            DataContentType::Data,
            0,
            vec![Some(Literal::int(1))],
            7,
        );
        let new_file = file(
            "new.parquet",
            DataContentType::Data,
            0,
            vec![Some(Literal::long(2))],
            3,
        );
        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![new_file],
            vec![],
            vec![old_file.clone()],
            vec![],
        );
        let summary = producer
            .summary(&TestOperation, &[deleted_entry(old_file.clone())])
            .unwrap();
        let properties = &summary.additional_properties;
        assert!(properties.contains_key("partitions.x=1"), "{properties:?}");
        assert!(properties.contains_key("partitions.x=2"), "{properties:?}");

        // The removed file's manifest keeps the int-typed schema its value was written with.
        let manifests = producer
            .produce_manifests(&TestOperation, &DefaultManifestProcess, vec![
                deleted_entry(old_file),
            ])
            .await
            .unwrap();
        let mut x_types = Vec::new();
        for manifest_file in &manifests {
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            let x_type = manifest
                .metadata()
                .schema()
                .field_by_id(1)
                .unwrap()
                .field_type
                .clone();
            x_types.push((manifest.entries()[0].status(), *x_type));
        }
        x_types.sort_by_key(|(status, _)| *status as i32);
        assert_eq!(x_types, vec![
            (ManifestStatus::Added, Type::Primitive(PrimitiveType::Long)),
            (ManifestStatus::Deleted, Type::Primitive(PrimitiveType::Int)),
        ]);
    }

    #[tokio::test]
    async fn test_removed_file_with_a_bound_outside_the_promoted_type() {
        // `d` is a date when the file is written, then promoted to timestamp_ns, which cannot
        // represent the file's 0001-01-01 bound.
        let schema = |schema_id, d_type| {
            Schema::builder()
                .with_schema_id(schema_id)
                .with_fields(vec![
                    NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::required(2, "d", Type::Primitive(d_type)).into(),
                ])
                .build()
                .unwrap()
        };
        let metadata = TableMetadataBuilder::new(
            schema(0, PrimitiveType::Date),
            UnboundPartitionSpec::builder().build(),
            SortOrder::unsorted_order(),
            "s3://bucket/test/location".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .add_current_schema(schema(1, PrimitiveType::TimestampNs))
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = Table::builder()
            .metadata(metadata)
            .metadata_location("s3://bucket/test/location/metadata/v1.json")
            .identifier(TableIdent::from_strs(["ns1", "test1"]).unwrap())
            .file_io(FileIO::new_with_memory())
            .runtime(test_runtime())
            .build()
            .unwrap();

        let mut removed = file("old.parquet", DataContentType::Data, 0, vec![], 7);
        removed.lower_bounds = HashMap::from([(1, Datum::long(1)), (2, Datum::date(-719_162))]);
        removed.upper_bounds = HashMap::from([(1, Datum::long(9)), (2, Datum::date(0))]);
        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![removed.clone()],
            vec![],
        );
        let manifests = producer
            .produce_manifests(&TestOperation, &DefaultManifestProcess, vec![
                deleted_entry(removed),
            ])
            .await
            .unwrap();

        // The out-of-range bound is dropped, the representable ones are kept or promoted.
        let manifest = table.manifest_reader().read(&manifests[0]).await.unwrap();
        let data_file = manifest.entries()[0].data_file();
        assert_eq!(
            data_file.lower_bounds(),
            &HashMap::from([(1, Datum::long(1))])
        );
        assert_eq!(
            data_file.upper_bounds(),
            &HashMap::from([(1, Datum::long(9)), (2, Datum::timestamp_nanos(0))])
        );
    }

    #[test]
    fn test_promote_bound() {
        let decimal = |precision| PrimitiveType::Decimal {
            precision,
            scale: 2,
        };
        // Kept, or promoted along Iceberg's type promotions.
        for (bound, target, expected) in [
            (Datum::int(7), PrimitiveType::Int, Datum::int(7)),
            (Datum::int(7), PrimitiveType::Long, Datum::long(7)),
            (
                Datum::float(1.5_f32),
                PrimitiveType::Double,
                Datum::double(1.5_f64),
            ),
            (
                Datum::date(1),
                PrimitiveType::Timestamp,
                Datum::timestamp_micros(86_400_000_000),
            ),
            (
                Datum::date(1),
                PrimitiveType::TimestampNs,
                Datum::timestamp_nanos(86_400_000_000_000),
            ),
            // 0001-01-01 is within the microsecond range.
            (
                Datum::date(-719_162),
                PrimitiveType::Timestamp,
                Datum::timestamp_micros(-719_162 * 86_400_000_000),
            ),
            (
                Datum::new(decimal(9), PrimitiveLiteral::Int128(1234)),
                decimal(18),
                Datum::new(decimal(18), PrimitiveLiteral::Int128(1234)),
            ),
        ] {
            assert_eq!(promote_bound(bound, &target), Some(expected));
        }
        // Narrowing, unrelated types, promotions the spec does not allow and values outside
        // the target's range are dropped.
        for (bound, target) in [
            (Datum::date(1), PrimitiveType::Timestamptz),
            (Datum::date(1), PrimitiveType::TimestamptzNs),
            // 0001-01-01 is before the earliest nanosecond timestamp.
            (Datum::date(-719_162), PrimitiveType::TimestampNs),
            (Datum::date(i32::MIN), PrimitiveType::TimestampNs),
            (Datum::date(i32::MAX), PrimitiveType::Timestamp),
            (Datum::long(7), PrimitiveType::Int),
            (Datum::double(1.5_f64), PrimitiveType::Float),
            (Datum::string("a"), PrimitiveType::Long),
            (
                Datum::new(decimal(18), PrimitiveLiteral::Int128(1234)),
                decimal(9),
            ),
        ] {
            assert_eq!(promote_bound(bound, &target), None);
        }
    }

    #[tokio::test]
    async fn test_deleted_entries_are_written_by_content_type() {
        let table = make_v2_minimal_table();
        let partition = || vec![Some(Literal::long(1))];
        let data = file("data.parquet", DataContentType::Data, 0, partition(), 10);
        let deletes = file(
            "deletes.parquet",
            DataContentType::PositionDeletes,
            0,
            partition(),
            5,
        );

        let mut producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![data.clone()],
            vec![deletes.clone()],
        );
        let manifests = producer
            .produce_manifests(&TestOperation, &DefaultManifestProcess, vec![
                deleted_entry(data),
                deleted_entry(deletes),
            ])
            .await
            .unwrap();
        assert_eq!(manifests.len(), 2);

        let mut contents = Vec::new();
        for manifest_file in &manifests {
            assert_eq!(manifest_file.deleted_files_count, Some(1));
            let manifest = table.manifest_reader().read(manifest_file).await.unwrap();
            let entry = &manifest.entries()[0];
            assert_eq!(entry.status(), ManifestStatus::Deleted);
            contents.push((manifest_file.content, entry.file_path().to_string()));
        }
        contents.sort_by_key(|(_, path)| path.clone());
        assert_eq!(contents, vec![
            (ManifestContentType::Data, "data.parquet".to_string()),
            (ManifestContentType::Deletes, "deletes.parquet".to_string()),
        ]);
    }

    struct DeleteOperation;

    impl SnapshotValidator for DeleteOperation {}

    impl SnapshotProduceOperation for DeleteOperation {
        fn operation(&self) -> Operation {
            Operation::Delete
        }

        async fn delete_entries(&self, _: &SnapshotProducer<'_>) -> Result<Vec<ManifestEntry>> {
            Ok(vec![])
        }

        async fn existing_manifest(&self, _: &SnapshotProducer<'_>) -> Result<Vec<ManifestFile>> {
            Ok(vec![])
        }
    }

    #[test]
    fn test_summary_counts_deleted_data_files() {
        let table = make_v2_minimal_table();
        let deleted = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/deleted.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(2)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(300))]))
            .build()
            .unwrap();
        // The summary counts the entries this commit marks Deleted, which carry the file's
        // metrics as the table recorded them.
        let deleted_entry = deleted_entry(deleted.clone());

        let producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![deleted],
            vec![],
        );
        let summary = producer
            .summary(&DeleteOperation, &[deleted_entry])
            .unwrap();
        let properties = &summary.additional_properties;

        assert_eq!(properties.get("deleted-data-files").unwrap(), "1");
        assert_eq!(properties.get("deleted-records").unwrap(), "2");
        assert_eq!(properties.get("removed-files-size").unwrap(), "100");
    }

    #[tokio::test]
    async fn test_new_manifest_writer_uses_the_given_schema_and_spec() {
        let table = make_v2_minimal_table();
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(7)
                .with_fields(vec![
                    NestedField::required(1, "a", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let partition_spec = Arc::new(
            PartitionSpec::builder(schema.clone())
                .with_spec_id(3)
                .add_partition_field("a", "a", Transform::Identity)
                .unwrap()
                .build()
                .unwrap(),
        );

        let producer = SnapshotProducer::new(
            &table,
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let first = producer
            .new_manifest_writer(
                ManifestContentType::Data,
                schema.clone(),
                partition_spec.clone(),
            )
            .unwrap()
            .write_manifest_file()
            .await
            .unwrap();
        let second = producer
            .new_manifest_writer(ManifestContentType::Data, schema.clone(), partition_spec)
            .unwrap()
            .write_manifest_file()
            .await
            .unwrap();

        assert_ne!(first.manifest_path, second.manifest_path);

        let bytes = table
            .file_io()
            .new_input(&first.manifest_path)
            .unwrap()
            .read()
            .await
            .unwrap();
        let metadata = Manifest::parse_avro(&bytes).unwrap().into_parts().1;

        // Not the table's defaults, which are schema 0 and spec 0.
        assert_eq!(metadata.schema_id(), 7);
        assert_eq!(metadata.schema().as_ref(), schema.as_ref());
        assert_eq!(metadata.partition_spec().spec_id(), 3);
        assert_eq!(first.partition_spec_id, 3);
    }
}
