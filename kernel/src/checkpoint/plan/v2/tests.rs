use std::collections::HashSet;
use std::num::NonZero;
use std::sync::Arc;

use rstest::rstest;
use serde_json::json;
use test_utils::table_builder::{FeatureSet, LogState, TestTableBuilder};

use super::super::tests::add;
use super::super::write_tests::file_bytes;
use crate::checkpoint::{CheckpointKind, SelectedCheckpointType};
use crate::engine::arrow_data::EngineDataArrowExt as _;
use crate::engine::{DelegatingEngine, sync::SyncEngine};
use crate::last_checkpoint_hint::LastCheckpointHint;
use crate::path::ParsedLogPath;
use crate::plans::ir::nodes::Operator;
use crate::plans::{IoOperation, Operation, PlanExecutor, PlanResult};
use crate::unit_test_utils::plans::json_rows;
use crate::{Engine, FileMeta, KernelError, KernelResult, Snapshot};

fn read_rows(engine: &dyn Engine, file: &FileMeta) -> KernelResult<Vec<serde_json::Value>> {
    let parquet = engine.parquet_handler();
    let schema = parquet.read_parquet_footer(file)?.schema;
    let batches = parquet
        .read_parquet_files(std::slice::from_ref(file), schema, None)?
        .map(|batch| batch?.try_into_record_batch())
        .collect::<KernelResult<Vec<_>>>()?;
    json_rows(&batches, false)
}

#[rstest]
#[case::empty(0, None, 1, 0)]
#[case::predecessor_and_tail(2, Some(1), 2, 4)]
fn checkpoint_v2_round_trips(
    #[case] version: u64,
    #[case] predecessor: Option<u64>,
    #[case] num_sidecars: usize,
    #[case] num_adds: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: an empty V2 table or a nonempty one with a predecessor and a commit tail.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_log_state(
            LogState::with_latest_version(version)
                .maybe_with_checkpoint_at(predecessor)
                .with_sidecars_if_enabled(Some(1)),
        )
        .with_data(2, 1)
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let writer = snapshot.clone().create_checkpoint_writer(&engine)?;
    let log = &snapshot.log_segment().log_root;
    let storage = engine.storage_handler();
    let target = NonZero::new(1).unwrap();
    // WHEN: the writer publishes sidecars, the manifest, and the checkpoint hint.
    writer.write_declarative_v2_checkpoint(&engine, target)?;

    // THEN: the root contains just manifest actions and the hint describes all files.
    let manifest = storage.head(&writer.checkpoint_path()?)?;
    let manifest_rows = read_rows(&engine, &manifest)?;
    assert_eq!(manifest_rows.len(), 3 + num_sidecars);
    assert!(
        manifest_rows
            .iter()
            .any(|row| row["checkpointMetadata"]["version"] == version)
    );
    assert!(
        manifest_rows
            .iter()
            .all(|row| row["add"].is_null() && row["remove"].is_null())
    );
    let hint_path = LastCheckpointHint::path(log)?;
    let hint_bytes = file_bytes(&engine, &hint_path)?;
    let hint: LastCheckpointHint = serde_json::from_slice(&hint_bytes)?;
    assert_eq!(hint.version, version);
    assert_eq!(hint.parts, None);
    assert_eq!(hint.size, (manifest_rows.len() + num_adds) as i64);
    assert_eq!(hint.num_of_add_files, Some(num_adds as i64));

    // WHEN: earlier log files are pruned and the hint is present or missing.
    for file in storage.list_from(log, None)? {
        let file = file?;
        if ParsedLogPath::new(file.clone()).is_some_and(|path| path.version < version) {
            storage.delete(&file.location)?;
        }
    }
    for with_hint in [true, false] {
        if !with_hint {
            storage.delete(&hint_path)?;
        }
        // THEN: a fresh snapshot selects the manifest and reopens its sidecars.
        let reloaded = Snapshot::builder_for(table.table_root()).build(&engine)?;
        assert_eq!(reloaded.version(), version);
        assert_eq!(reloaded.log_segment().checkpoint_version, Some(version));
        assert_eq!(
            reloaded.table_configuration().metadata(),
            snapshot.table_configuration().metadata()
        );
        assert_eq!(
            reloaded.table_configuration().protocol(),
            snapshot.table_configuration().protocol()
        );
        let info = reloaded.checkpoint_info(&engine)?.unwrap();
        assert_eq!(info.checkpoint_type(), SelectedCheckpointType::V2);
        assert_eq!(info.kind(), CheckpointKind::Manifest);
        assert_eq!(info.sidecars.len(), num_sidecars);
        let mut size_on_disk = manifest.size;
        let mut add_paths = HashSet::new();
        for sidecar in info.sidecars.iter() {
            let file = storage.head(&sidecar.location)?;
            assert_eq!(sidecar.size, file.size);
            size_on_disk += file.size;
            for row in read_rows(&engine, &file)? {
                let path = row["add"]["path"].as_str().unwrap().to_owned();
                assert!(add_paths.insert(path));
                assert_eq!(row["add"]["dataChange"], false);
            }
        }
        assert_eq!(add_paths.len(), num_adds);
        assert_eq!(hint.size_in_bytes, Some(size_on_disk as i64));
    }
    Ok(())
}

#[test]
fn checkpoint_v2_preserves_undated_transaction_and_reconciles_removes()
-> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a V2 table with retention enabled and two commits with overlapping actions.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .build()?;
    let engine = SyncEngine::new_with_store(table.store().clone());
    let initial = Snapshot::builder_for(table.table_root()).build(&engine)?;
    let log = &initial.log_segment().log_root;
    let storage = engine.storage_handler();
    let mut metadata = serde_json::to_value(initial.table_configuration().metadata())?;
    metadata["configuration"]["delta.setTransactionRetentionDuration"] = json!("interval 1 day");
    let predecessor_commit = log.join("00000000000000000001.json")?;
    let tail_commit = log.join("00000000000000000002.json")?;
    let target = NonZero::new(2).unwrap();
    let commits = [
        (
            &predecessor_commit,
            vec![
                json!({"metaData": metadata}),
                add("expired.parquet", None),
                add("recent.parquet", None),
                add("live.parquet", None),
                json!({"txn": {"appId": "legacy", "version": 1, "lastUpdated": i64::MAX}}),
            ],
        ),
        (
            &tail_commit,
            vec![
                json!({"remove": {"path": "expired.parquet", "deletionTimestamp": 0, "dataChange": true}}),
                json!({"remove": {"path": "recent.parquet", "deletionTimestamp": i64::MAX, "dataChange": true}}),
                json!({"txn": {"appId": "legacy", "version": 2}}),
            ],
        ),
    ];
    // WHEN: both versions are checkpointed and only the second checkpoint remains.
    for (path, actions) in commits {
        let bytes = actions
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n");
        storage.put(path, bytes.into(), false)?;
        let snapshot = Snapshot::builder_for(table.table_root()).build(&engine)?;
        if path == &tail_commit {
            assert_eq!(snapshot.log_segment().checkpoint_version, Some(1));
            assert_eq!(
                snapshot.reader().get_app_id_version("legacy", &engine)?,
                Some(2)
            );
        }
        snapshot
            .create_checkpoint_writer(&engine)?
            .write_declarative_v2_checkpoint(&engine, target)?;
    }
    for path in [
        log.join("00000000000000000000.json")?,
        predecessor_commit,
        log.join("00000000000000000001.checkpoint.parquet")?,
        tail_commit,
    ] {
        storage.delete(&path)?;
    }

    // THEN: the surviving transaction, live add and retained remove reload from the checkpoint.
    let reloaded = Snapshot::builder_for(table.table_root())
        .at_version(2)
        .build(&engine)?;
    assert_eq!(reloaded.log_segment().checkpoint_version, Some(2));
    assert_eq!(
        reloaded.reader().get_app_id_version("legacy", &engine)?,
        Some(2)
    );
    let info = reloaded.checkpoint_info(&engine)?.unwrap();
    let mut rows = Vec::new();
    for sidecar in info.sidecars.iter() {
        rows.extend(read_rows(&engine, sidecar)?);
    }
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|row| row["add"]["path"] == "live.parquet"));
    assert!(
        rows.iter()
            .any(|row| row["remove"]["path"] == "recent.parquet")
    );
    let manifest = storage.head(&log.join("00000000000000000002.checkpoint.parquet")?)?;
    let hint: LastCheckpointHint =
        serde_json::from_slice(&file_bytes(&engine, &LastCheckpointHint::path(log)?)?)?;
    assert_eq!(
        hint.size,
        (read_rows(&engine, &manifest)?.len() + rows.len()) as i64
    );
    assert_eq!(hint.num_of_add_files, Some(1));
    Ok(())
}

struct FailWrite {
    inner: Arc<dyn PlanExecutor>,
    manifest: bool,
}

impl PlanExecutor for FailWrite {
    fn execute_op(&self, operation: Operation) -> KernelResult<PlanResult> {
        if self.manifest
            && let Operation::QueryPlan(plan) = &operation
            && plan
                .nodes
                .iter()
                .any(|node| matches!(node.op, Operator::WriteParquet(_)))
        {
            return Err(KernelError::generic("injected manifest write failure"));
        }
        if !self.manifest
            && matches!(
                &operation,
                Operation::IoOperation(IoOperation::WriteBytes { .. })
            )
        {
            return Err(KernelError::generic("injected hint write failure"));
        }
        self.inner.execute_op(operation)
    }
}

#[rstest]
#[case::manifest(true, "manifest", 1)]
#[case::hint(false, "hint", 2)]
fn checkpoint_v2_write_failure_keeps_previous_hint(
    #[case] fail_manifest: bool,
    #[case] failure_stage: &str,
    #[case] discoverable_version: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    // GIVEN: a predecessor checkpoint and an executor that fails a publication stage.
    let table = TestTableBuilder::new()
        .with_features(FeatureSet::new().v2_checkpoint())
        .with_log_state(LogState::with_latest_version(2).maybe_with_checkpoint_at(Some(1)))
        .build()?;
    let engine = Arc::new(SyncEngine::new_with_store(table.store().clone()));
    let snapshot = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    let writer = snapshot.clone().create_checkpoint_writer(engine.as_ref())?;
    let hint_path = LastCheckpointHint::path(&snapshot.log_segment().log_root)?;
    let pre_write = file_bytes(engine.as_ref(), &hint_path)?;
    let failing = DelegatingEngine::new(engine.clone()).with_plan_executor(Arc::new(FailWrite {
        inner: engine.require_plan_executor()?,
        manifest: fail_manifest,
    }));
    // WHEN: the plan encounters a manifest or hint write failure.
    let error = writer
        .write_declarative_v2_checkpoint(&failing, NonZero::new(1).unwrap())
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(&format!("injected {failure_stage} write failure")),
        "{error}"
    );
    // THEN: the old hint is preserved, and the new version is discoverable only if its root exists.
    assert_eq!(file_bytes(engine.as_ref(), &hint_path)?, pre_write);
    let reloaded = Snapshot::builder_for(table.table_root()).build(engine.as_ref())?;
    assert_eq!(
        reloaded.log_segment().checkpoint_version,
        Some(discoverable_version)
    );
    if !fail_manifest {
        // WHEN: the same stale writer retries a checkpoint whose manifest exists.
        let storage = engine.storage_handler();
        let log = &snapshot.log_segment().log_root;
        let files = || {
            storage
                .list_from(log, None)?
                .collect::<KernelResult<Vec<_>>>()
        };
        let before_retry = files()?;
        let retry =
            writer.write_declarative_v2_checkpoint(engine.as_ref(), NonZero::new(1).unwrap());
        // THEN: the retry reports the existing root without adding sidecars or changing the hint.
        assert!(matches!(
            retry,
            Err(crate::Error::Kernel(KernelError::FileAlreadyExists(_)))
        ));
        assert_eq!(files()?, before_retry);
        assert_eq!(file_bytes(engine.as_ref(), &hint_path)?, pre_write);
    }
    Ok(())
}
