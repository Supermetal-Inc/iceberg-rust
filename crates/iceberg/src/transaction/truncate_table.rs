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

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::{FuturesUnordered, StreamExt};
use uuid::Uuid;

use super::snapshot::{ManifestWriters, SnapshotProducer};
use super::{ActionCommit, ENTRIES_PER_YIELD, StatelessAction};
use crate::Result;
use crate::spec::{ManifestFile, ManifestReader, SnapshotSummaryCollector};
use crate::table::Table;

/// How many manifests are rewritten at once.
const REWRITE_CONCURRENCY: usize = 4;

/// How many entries one output manifest holds. A [`ManifestWriter`](crate::spec::ManifestWriter)
/// keeps its entries in memory until it writes the file, so this bounds each rewrite's memory.
const MAX_ENTRIES_PER_MANIFEST: usize = 32_768;

/// Removes all live data and delete files in one overwrite snapshot. Adds no snapshot when the
/// table has no live files.
#[derive(Clone)]
pub struct TruncateTableAction {
    snapshot_properties: HashMap<String, String>,
    entries_per_manifest: usize,
}

impl TruncateTableAction {
    pub(super) fn new() -> Self {
        Self {
            snapshot_properties: HashMap::new(),
            entries_per_manifest: MAX_ENTRIES_PER_MANIFEST,
        }
    }

    /// Set snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    async fn rewrite_manifest(
        reader: ManifestReader,
        manifest: ManifestFile,
        writers: ManifestWriters,
        entries_per_manifest: usize,
    ) -> Result<(Vec<ManifestFile>, SnapshotSummaryCollector)> {
        let mut entries = reader.read_entries(&manifest).await?;
        let mut summary = SnapshotSummaryCollector::default();
        let mut manifests = Vec::new();
        let mut writer = None;
        let mut written = 0;
        let mut decoded = 0_usize;
        while let Some(entry) = entries.next() {
            let mut entry = entry?;
            decoded += 1;
            if decoded.is_multiple_of(ENTRIES_PER_YIELD) {
                tokio::task::yield_now().await;
            }
            if !entry.is_alive() {
                continue;
            }

            entry.data_file = entry.data_file.without_stats();
            summary.remove_file_without_partition_metrics(entry.data_file());
            let current = match &mut writer {
                Some(current) => current,
                None => {
                    let metadata = entries.metadata();
                    writer.insert(writers.new_manifest_writer(
                        metadata.content,
                        metadata.schema.clone(),
                        Arc::new(metadata.partition_spec.clone()),
                    )?)
                }
            };
            current.add_delete_entry(entry)?;
            written += 1;
            if written == entries_per_manifest
                && let Some(full) = writer.take()
            {
                manifests.push(full.write_manifest_file().await?);
                written = 0;
            }
        }
        if let Some(writer) = writer {
            manifests.push(writer.write_manifest_file().await?);
        }
        Ok((manifests, summary))
    }
}

#[async_trait]
impl StatelessAction for TruncateTableAction {
    async fn commit(&self, table: &Table) -> Result<ActionCommit> {
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(ActionCommit::new(vec![], vec![]));
        };
        let mut inputs = table
            .manifest_list_reader(snapshot)
            .load()
            .await?
            .consume_entries()
            .into_iter()
            .filter(ManifestFile::may_have_live_files)
            .collect::<Vec<_>>();

        let producer = SnapshotProducer::new(
            table,
            // Each attempt needs its own paths so cleanup cannot delete a prior attempt's manifests.
            Uuid::now_v7(),
            HashMap::new(),
            vec![],
            vec![],
            vec![],
            vec![],
        );
        let writers = producer.manifest_writers.clone();
        let mut tasks = FuturesUnordered::new();
        let result = async {
            let mut manifests = Vec::new();
            let mut summary = SnapshotSummaryCollector::default();
            loop {
                while tasks.len() < REWRITE_CONCURRENCY
                    && let Some(input) = inputs.pop()
                {
                    tasks.push(
                        table
                            .runtime()
                            .io()
                            .spawn(Self::rewrite_manifest(
                                table.manifest_reader(),
                                input,
                                writers.clone(),
                                self.entries_per_manifest,
                            ))
                            .abort_on_drop(),
                    );
                }
                let Some(completed) = tasks.next().await else {
                    break;
                };
                let (output, removals) = completed??;
                manifests.extend(output);
                summary.merge(removals);
            }
            if manifests.is_empty() {
                return Ok(ActionCommit::new(vec![], vec![]));
            }

            let summary = summary.into_truncate_summary(self.snapshot_properties.clone());
            producer.commit_manifests(manifests, summary).await
        }
        .await;

        if result.is_err() {
            // Wait for every task to stop, so that none writes a manifest after the deletes.
            for task in &tasks {
                task.abort();
            }
            while tasks.next().await.is_some() {}
            if let Err(error) = writers.delete_manifests().await {
                tracing::warn!("Failed to delete truncate manifests: {error}");
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{
        DataContentType, DataFile, Datum, FormatVersion, ManifestContentType, ManifestEntry,
        ManifestStatus, Operation, Schema, Struct, Summary, TableMetadataBuilder,
        UnboundPartitionSpec,
    };
    use crate::test_utils::{commit_with_fresh_state, make_encrypted_table};
    use crate::transaction::Transaction;
    use crate::transaction::fork_test_utils::{
        data_file, first_snapshot, make_v3_minimal_table, pos_delete_v2, table_with_snapshot,
    };
    use crate::transaction::tests::{make_v1_table, make_v2_minimal_table};

    async fn append(table: &Table, files: impl IntoIterator<Item = DataFile>) -> Table {
        let action = Transaction::new(table).fast_append().add_data_files(files);
        let mut commit = commit_with_fresh_state(action, table).await.unwrap();
        table_with_snapshot(table, first_snapshot(commit.take_updates()))
    }

    #[tokio::test]
    async fn deletes_live_files_under_their_own_specs_and_counts_removals() {
        for base in [
            make_v1_table(),
            make_v2_minimal_table(),
            make_v3_minimal_table(),
        ] {
            let version = base.metadata().format_version();
            let old_spec = base.metadata().default_partition_spec().clone();
            let old_schema = base.metadata().current_schema().clone();
            // The current schema cannot type the old spec's partition values.
            let without_partition_source = Schema::builder()
                .with_schema_id(old_schema.schema_id() + 1)
                .with_fields(
                    old_schema
                        .as_struct()
                        .fields()
                        .iter()
                        .filter(|field| field.id != old_spec.fields()[0].source_id)
                        .cloned()
                        .collect::<Vec<_>>(),
                )
                .build()
                .unwrap();
            let metadata = base
                .metadata()
                .clone()
                .into_builder(None)
                .add_partition_spec(UnboundPartitionSpec::builder().build())
                .unwrap()
                .set_default_partition_spec(TableMetadataBuilder::LAST_ADDED)
                .unwrap()
                .add_current_schema(without_partition_source)
                .unwrap()
                .build()
                .unwrap()
                .metadata;
            let table = base.clone().with_metadata(Arc::new(metadata));
            let producer = SnapshotProducer::new(
                &table,
                Uuid::now_v7(),
                HashMap::new(),
                vec![],
                vec![],
                vec![],
                vec![],
            );
            let mut writer = producer
                .new_manifest_writer(
                    ManifestContentType::Data,
                    old_schema.clone(),
                    old_spec.clone(),
                )
                .unwrap();
            let mut old = data_file("a.parquet", &base);
            let mut with_stats = old.clone();
            with_stats.column_sizes.insert(1, 80);
            with_stats.value_counts.insert(1, 10);
            with_stats.null_value_counts.insert(1, 0);
            with_stats.nan_value_counts.insert(1, 0);
            with_stats.lower_bounds.insert(1, Datum::long(100));
            with_stats.upper_bounds.insert(1, Datum::long(100));
            with_stats.split_offsets = Some(vec![4]);
            writer.add_existing_file(with_stats, 1, 2, Some(3)).unwrap();
            writer
                .add_delete_file(data_file("gone.parquet", &base), 1, Some(1))
                .unwrap();
            let mut inputs = vec![writer.write_manifest_file().await.unwrap()];

            let mut new = data_file("b.parquet", &table);
            new.partition = Struct::empty();
            let mut writer = producer
                .new_manifest_writer(
                    ManifestContentType::Data,
                    table.metadata().current_schema().clone(),
                    table.metadata().default_partition_spec().clone(),
                )
                .unwrap();
            writer.add_file(new.clone(), 7).unwrap();
            inputs.push(writer.write_manifest_file().await.unwrap());
            if version == FormatVersion::V3 {
                old.first_row_id = Some(0);
                new.first_row_id = Some(10);
            }
            let seq = table.metadata().next_sequence_number();
            let mut expected = vec![(old, 2, 3), (new, 7, seq)];
            if version != FormatVersion::V1 {
                let mut delete = pos_delete_v2("c.parquet", &base);
                if version == FormatVersion::V3 {
                    delete.content = DataContentType::EqualityDeletes;
                    delete.equality_ids = Some(vec![1]);
                }
                let mut writer = producer
                    .new_manifest_writer(
                        ManifestContentType::Deletes,
                        old_schema.clone(),
                        old_spec.clone(),
                    )
                    .unwrap();
                writer.add_file(delete.clone(), 8).unwrap();
                inputs.push(writer.write_manifest_file().await.unwrap());
                expected.push((delete, 8, seq));
            }

            let parent = Summary {
                operation: Operation::Overwrite,
                additional_properties: HashMap::from([
                    ("total-data-files".into(), "91".into()),
                    ("total-records".into(), "910".into()),
                ]),
            };
            let mut commit = producer.commit_manifests(inputs, parent).await.unwrap();
            let table = table_with_snapshot(&table, first_snapshot(commit.take_updates()));
            let mut commit = Transaction::new(&table)
                .truncate_table()
                .set_snapshot_properties(HashMap::from([
                    ("source".into(), "ingest".into()),
                    ("total-data-files".into(), "7".into()),
                ]))
                .commit(&table)
                .await
                .unwrap();
            let snapshot = Arc::new(first_snapshot(commit.take_updates()));
            let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
            let mut actual = Vec::new();
            for file in list.entries() {
                let manifest = table.manifest_reader().read(file).await.unwrap();
                let metadata = manifest.metadata();
                assert_eq!(metadata.format_version, version);
                let expected_schema = if file.partition_spec_id == old_spec.spec_id() {
                    &old_schema
                } else {
                    table.metadata().current_schema()
                };
                assert_eq!(&metadata.schema, expected_schema);
                actual.extend(
                    manifest
                        .into_parts()
                        .0
                        .into_iter()
                        .map(Arc::unwrap_or_clone),
                );
            }
            actual.sort_by(|a, b| a.file_path().cmp(b.file_path()));
            let expected = expected
                .into_iter()
                .map(|(data_file, data_seq, file_seq)| {
                    let (data_seq, file_seq) = if version == FormatVersion::V1 {
                        (0, 0)
                    } else {
                        (data_seq, file_seq)
                    };
                    ManifestEntry {
                        status: ManifestStatus::Deleted,
                        snapshot_id: Some(snapshot.snapshot_id()),
                        sequence_number: Some(data_seq),
                        file_sequence_number: Some(file_seq),
                        data_file,
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);

            let mut properties = HashMap::from([
                ("source", "ingest"),
                ("deleted-data-files", "2"),
                ("deleted-records", "20"),
                (
                    "removed-files-size",
                    if version == FormatVersion::V1 {
                        "200"
                    } else {
                        "250"
                    },
                ),
                ("total-data-files", "0"),
                ("total-records", "0"),
                ("total-files-size", "0"),
                ("total-delete-files", "0"),
                ("total-position-deletes", "0"),
                ("total-equality-deletes", "0"),
                (
                    "iceberg-version",
                    concat!("Apache Iceberg Rust ", env!("CARGO_PKG_VERSION")),
                ),
            ]);
            match version {
                FormatVersion::V1 => {}
                FormatVersion::V2 => properties.extend([
                    ("removed-delete-files", "1"),
                    ("removed-position-delete-files", "1"),
                    ("removed-position-deletes", "5"),
                ]),
                FormatVersion::V3 => properties.extend([
                    ("removed-delete-files", "1"),
                    ("removed-equality-delete-files", "1"),
                    ("removed-equality-deletes", "5"),
                ]),
            }
            assert_eq!(snapshot.summary(), &Summary {
                operation: Operation::Overwrite,
                additional_properties: properties
                    .into_iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect(),
            });
        }
    }

    #[tokio::test]
    async fn splits_large_manifests_without_losing_or_repeating_files() {
        let base = make_v2_minimal_table();
        let paths = ["a", "b", "c", "d", "e"];
        let table = append(&base, paths.map(|path| data_file(path, &base))).await;

        let mut action = Transaction::new(&table).truncate_table();
        action.entries_per_manifest = 2;
        let mut commit = action.commit(&table).await.unwrap();
        let snapshot = Arc::new(first_snapshot(commit.take_updates()));
        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let mut groups = Vec::new();
        for file in list.entries() {
            let manifest = table.manifest_reader().read(file).await.unwrap();
            groups.push(
                manifest
                    .entries()
                    .iter()
                    .map(|entry| entry.file_path().to_string())
                    .collect::<Vec<_>>(),
            );
        }
        assert_eq!(groups, [vec!["a", "b"], vec!["c", "d"], vec!["e"]]);
    }

    #[tokio::test]
    async fn v3_append_after_truncate_continues_the_row_range() {
        let base = make_v3_minimal_table();
        let table = append(&base, [data_file("a", &base)]).await;
        let mut commit = Transaction::new(&table)
            .truncate_table()
            .commit(&table)
            .await
            .unwrap();
        let empty = table_with_snapshot(&table, first_snapshot(commit.take_updates()));
        let appended = append(&empty, [data_file("b", &empty)]).await;
        let ranges = [&table, &empty, &appended].map(|table| {
            let metadata = table.metadata();
            (
                metadata.current_snapshot().unwrap().row_range(),
                metadata.next_row_id(),
            )
        });
        assert_eq!(ranges, [
            (Some((0, 10)), 10),
            (Some((10, 0)), 10),
            (Some((10, 10)), 20),
        ]);
    }

    #[tokio::test]
    async fn writes_readable_encrypted_manifests() {
        let base = make_encrypted_table().await;
        let mut file = data_file("memory:///table/data/a.parquet", &base);
        file.partition = Struct::empty();
        let table = append(&base, [file.clone()]).await;
        let mut commit = Transaction::new(&table)
            .truncate_table()
            .commit(&table)
            .await
            .unwrap();
        let snapshot = Arc::new(first_snapshot(commit.take_updates()));
        assert!(snapshot.encryption_key_id().is_some());
        let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
        let [output] = list.entries() else {
            panic!("expected one manifest")
        };
        assert!(output.key_metadata.is_some());
        let manifest = table.manifest_reader().read(output).await.unwrap();
        let [entry] = manifest.entries() else {
            panic!("expected one entry")
        };
        assert_eq!(
            (entry.file_path(), entry.status()),
            (file.file_path(), ManifestStatus::Deleted)
        );
    }

    #[tokio::test]
    async fn empty_table_and_second_truncate_produce_no_snapshot() {
        let base = make_v2_minimal_table();
        let table = append(&base, [data_file("a", &base)]).await;
        let action = Transaction::new(&table).truncate_table();
        let mut commit = action.commit(&table).await.unwrap();
        let empty = table_with_snapshot(&table, first_snapshot(commit.take_updates()));
        for table in [base, empty] {
            let mut commit = action.commit(&table).await.unwrap();
            assert!(commit.take_updates().is_empty());
            assert!(commit.take_requirements().is_empty());
        }
    }

    #[tokio::test]
    async fn later_block_read_error_removes_written_manifests() {
        use std::collections::BTreeSet;
        use std::fs;
        use std::future::poll_fn;
        use std::pin::pin;

        use tempfile::TempDir;

        use crate::io::FileIO;
        use crate::runtime::Runtime;

        let dir = TempDir::new().unwrap();
        let base = make_v2_minimal_table();
        let mut metadata = base.metadata().clone();
        metadata.location = dir.path().to_str().unwrap().to_string();
        let base = Table::builder()
            .identifier(base.identifier().clone())
            .metadata(metadata)
            .file_io(FileIO::new_with_fs())
            .runtime(Runtime::current())
            .build()
            .unwrap();
        let files = (0..1000).map(|i| data_file(&format!("s3://bucket/data/{i}.parquet"), &base));
        let table = append(&base, files).await;
        let snapshot = table.metadata().current_snapshot().unwrap();
        let list = table.manifest_list_reader(snapshot).load().await.unwrap();
        let input = &list.entries()[0];
        let mut bytes = fs::read(&input.manifest_path).unwrap();
        // Corrupt the last block's sync marker.
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&input.manifest_path, bytes).unwrap();
        let mut entries = table.manifest_reader().read_entries(input).await.unwrap();
        let expected = entries.find_map(Result::err).unwrap();

        let files = || {
            fs::read_dir(dir.path().join("metadata"))
                .unwrap()
                .map(|file| file.unwrap().path())
                .collect::<BTreeSet<_>>()
        };
        let before = files();
        let mut action = Transaction::new(&table).truncate_table();
        action.entries_per_manifest = 100;
        let mut commit = pin!(action.commit(&table));
        let mut written = false;
        // The worker runs between polls. The next poll can clean up all its output.
        let result = poll_fn(|cx| {
            written |= files().len() > before.len();
            commit.as_mut().poll(cx)
        })
        .await;
        assert!(written);
        let Err(error) = result else {
            panic!("expected a read error")
        };
        assert_eq!(error.to_string(), expected.to_string());
        assert_eq!(files(), before);
    }
}
