use std::collections::HashSet;
use std::num::NonZero;
use std::time::Instant;

use url::Url;

use super::{
    CheckpointResult, NUM_ACTIONS, NUM_ADDS, checkpoint_file_projection, elapsed_ns,
    file_retention_predicate, non_content_retention_predicate, write_checkpoint_plan,
};
use crate::action_reconciliation::RetentionCalculator as _;
use crate::action_reconciliation::plan::action_set::ActionSet;
use crate::actions::{
    CHECKPOINT_METADATA_FIELD, CHECKPOINT_METADATA_NAME, CheckpointMetadata, SET_TRANSACTION_FIELD,
    SET_TRANSACTION_NAME, SIDECAR_FIELD, SIDECAR_NAME, Sidecar,
};
use crate::checkpoint::CheckpointWriter;
use crate::expressions::{Expression as Expr, Scalar, col, column_name, null_lit};
use crate::file_namer::FileNamer;
use crate::metrics::{DeclarativeCheckpointWriteOutcome, DeclarativeCheckpointWriteReport};
use crate::plans::ir::nodes::{Agg, StatsAgg, WriteMultiParquetFiles};
use crate::plans::{Plan, PlanBuilder, PlanExecutor};
use crate::schema::ToSchema as _;
use crate::{Engine, FileMetaRaw, KernelError, Result, resolve_file_uri};

const MANIFEST_ACTIONS: ActionSet = ActionSet {
    live_adds: false,
    include_tombstones: false,
    ..ActionSet::ALL
};

struct PreparedCheckpoint {
    manifest_path: Url,
    manifest_actions: PlanBuilder,
    sidecar_directory: Url,
    sidecar_plan: Plan,
}

#[derive(delta_kernel_derive::ToSchema, delta_kernel_derive::TryFromStructData)]
struct SidecarResult {
    file_name: String,
    file: FileMetaRaw,
    num_actions: i64,
    num_adds: i64,
}

#[derive(Default)]
struct SidecarOutput {
    files: Vec<Sidecar>,
    num_actions: i64,
    num_adds: i64,
    size_bytes: i64,
}

impl SidecarOutput {
    fn validate(directory: &Url, results: Vec<SidecarResult>) -> Result<Self> {
        if results.is_empty() {
            return Err(KernelError::checkpoint_write("Expected at least one sidecar").into());
        }
        let mut output = Self::default();
        let mut names = HashSet::new();
        for result in results {
            let name = result.file_name;
            if !name.ends_with(".parquet") || name.contains(['/', '\\', '?', '#', ':', '%']) {
                return Err(
                    KernelError::checkpoint_write("Invalid checkpoint sidecar name").into(),
                );
            }
            let location = resolve_file_uri(directory, &name)?;
            if location.as_str() != result.file.location
                || !names.insert(location)
                || result.file.size <= 0
                || result.num_adds < 0
                || result.num_adds > result.num_actions
            {
                return Err(
                    KernelError::checkpoint_write("Invalid checkpoint sidecar result").into(),
                );
            }
            output.num_actions = checked_total(output.num_actions, result.num_actions)?;
            output.num_adds = checked_total(output.num_adds, result.num_adds)?;
            output.size_bytes = checked_total(output.size_bytes, result.file.size)?;
            output.files.push(Sidecar::new(
                name,
                result.file.size,
                result.file.last_modified,
                None,
            ));
        }
        Ok(output)
    }
}

fn checked_total(left: i64, right: i64) -> Result<i64> {
    left.checked_add(right).ok_or_else(|| {
        KernelError::checkpoint_write("Checkpoint size or action count overflowed").into()
    })
}

impl CheckpointWriter {
    /// Experimentally writes a V2 checkpoint with sidecars and a classic-named Parquet manifest.
    /// The row target is soft; files can exceed it at batch boundaries. A table with no file
    /// actions gets one empty sidecar. The hint is published only after the manifest is validated.
    ///
    /// Requires a V2 checkpoint writer and an engine that executes the Parquet write plans. A
    /// failure can leave published sidecars or a manifest. If the manifest already exists, a retry
    /// returns `FileAlreadyExists` without writing more sidecars or replacing the hint.
    #[tracing::instrument(
        name = "checkpoint.write_declarative_v2",
        skip_all,
        fields(enable_call_frame, metric_context, version = self.snapshot.version()),
        err
    )]
    pub fn write_declarative_v2_checkpoint(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar: NonZero<u64>,
    ) -> Result<()> {
        self.with_declarative_checkpoint_write_report(|report| {
            let executor = engine.require_plan_executor()?;
            if !self.schema_context.is_v2 {
                return Err(
                    KernelError::unsupported("This plan requires a V2 checkpoint writer").into(),
                );
            }
            self.ensure_version_not_checkpointed(report)?;
            self.write_declarative_v2(engine, executor.as_ref(), file_actions_per_sidecar, report)
        })
    }

    fn write_declarative_v2(
        &self,
        engine: &dyn Engine,
        executor: &dyn PlanExecutor,
        file_actions_per_sidecar: NonZero<u64>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<()> {
        let start = Instant::now();
        let plans = self.prepare_declarative_v2(engine, file_actions_per_sidecar, report);
        report.planning.duration_ns = elapsed_ns(start);
        let PreparedCheckpoint {
            manifest_path,
            manifest_actions,
            sidecar_directory,
            sidecar_plan,
        } = plans?;
        report.planning.num_plan_nodes = sidecar_plan.nodes.len() as u64;
        let results = Self::execute_checkpoint_plan(executor, sidecar_plan, report)?;
        report.outcome = DeclarativeCheckpointWriteOutcome::ValidationError;
        let sidecars = SidecarOutput::validate(&sidecar_directory, results)?;

        report.outcome = DeclarativeCheckpointWriteOutcome::PlanningError;
        let start = Instant::now();
        let manifest_schema = manifest_actions.schema().clone();
        let manifest_plan = (|| {
            let checkpoint_metadata = CheckpointMetadata::new(self.version, None);
            let rows = std::iter::once((CHECKPOINT_METADATA_NAME, checkpoint_metadata.into()))
                .chain(
                    sidecars
                        .files
                        .into_iter()
                        .map(|sidecar| (SIDECAR_NAME, sidecar.into())),
                )
                .map(|(name, action): (&str, Scalar)| {
                    manifest_schema
                        .fields()
                        .map(|field| {
                            if field.name() == name {
                                action.clone()
                            } else {
                                Scalar::null(field.data_type().clone())
                            }
                        })
                        .collect()
                })
                .collect();
            let descriptors = PlanBuilder::values(manifest_schema.clone(), rows)?;
            write_checkpoint_plan(
                [manifest_actions, descriptors],
                manifest_schema.clone(),
                manifest_path,
            )
        })();
        report.planning.duration_ns += elapsed_ns(start);
        let manifest_plan = manifest_plan?;
        report.planning.num_plan_nodes += manifest_plan.nodes.len() as u64;

        let result: CheckpointResult =
            Self::execute_checkpoint_plan(executor, manifest_plan, report)?;
        let mut statistics = self.validate_checkpoint_result(result, report)?;
        statistics.num_actions = checked_total(statistics.num_actions, sidecars.num_actions)?;
        statistics.num_of_add_files = sidecars.num_adds;
        statistics.size_in_bytes = checked_total(statistics.size_in_bytes, sidecars.size_bytes)?;
        self.write_checkpoint_hint(executor, statistics, manifest_schema, report)
    }

    fn prepare_declarative_v2(
        &self,
        engine: &dyn Engine,
        file_actions_per_sidecar: NonZero<u64>,
        report: &mut DeclarativeCheckpointWriteReport,
    ) -> Result<PreparedCheckpoint> {
        let manifest_path = self.checkpoint_path()?;
        match engine.storage_handler().head(&manifest_path) {
            Ok(_) => {
                report.outcome = DeclarativeCheckpointWriteOutcome::FileAlreadyExists;
                return Err(KernelError::FileAlreadyExists(manifest_path.to_string()).into());
            }
            Err(error) if matches!(error.without_backtrace(), KernelError::FileNotFound(_)) => {}
            Err(error) => return Err(error.into()),
        }
        let transaction_cutoff = self.get_transaction_expiration_timestamp()?;
        let checkpoint_info = self.resolve_checkpoint_info(engine, report)?;
        let mut content = self
            .metadata_planner(ActionSet::live_adds_with_tombstones())?
            .with_checkpoint_info(checkpoint_info.clone());
        let content_replay = content.replay();
        Self::record_replay(content.report(), report);
        let actions = content_replay?
            .filter(file_retention_predicate(
                self.deleted_file_retention_timestamp()?,
            ))?
            .project_patch(|patch| {
                checkpoint_file_projection(patch)
                    .drop_if_exists_at(["add"], "backReference")
                    .drop_if_exists_at(["remove"], "backReference")
            })?;
        let directory = self
            .snapshot
            .log_segment()
            .log_root
            .join("_sidecars/")
            .map_err(KernelError::from)?;
        let write = WriteMultiParquetFiles::try_new(
            actions.schema().clone(),
            directory.clone(),
            FileNamer::for_sidecar(self.snapshot.version()),
            [
                StatsAgg::new(NUM_ACTIONS, Agg::count_star()),
                StatsAgg::new(NUM_ADDS, Agg::count(column_name!("add"))),
            ],
        )?
        .with_target_rows_per_file(file_actions_per_sidecar)
        .with_emit_empty_file(true);
        let sidecar_plan = PlanBuilder::write_multi_parquet_files([actions], write)?
            .project(
                Expr::struct_from([
                    col!("file_name"),
                    Expr::struct_from([col!("location"), col!("size"), col!("last_modified")]),
                    col!(NUM_ACTIONS),
                    col!(NUM_ADDS),
                ]),
                SidecarResult::schema_ref().clone(),
            )?
            .build()?;
        let mut metadata = crate::action_reconciliation::plan::MetadataPlanner::new(
            self.snapshot.log_segment(),
            MANIFEST_ACTIONS,
            false,
        )
        .with_checkpoint_info(checkpoint_info);
        let metadata_replay = metadata.replay();
        Self::record_replay(metadata.report(), report);
        let manifest_actions = metadata_replay?
            .filter(non_content_retention_predicate(
                transaction_cutoff,
                /* retain_undated_txns */ true,
            ))?
            .project_patch(|patch| {
                patch
                    .drop(super::VERSION)
                    .drop(SET_TRANSACTION_NAME)
                    .prepend(SET_TRANSACTION_FIELD.clone(), col!(SET_TRANSACTION_NAME))
                    .append(
                        CHECKPOINT_METADATA_FIELD.clone(),
                        null_lit(CHECKPOINT_METADATA_FIELD.data_type().clone()),
                    )
                    .append(
                        SIDECAR_FIELD.clone(),
                        null_lit(SIDECAR_FIELD.data_type().clone()),
                    )
            })?;
        Ok(PreparedCheckpoint {
            manifest_path,
            manifest_actions,
            sidecar_directory: directory,
            sidecar_plan,
        })
    }
}

#[cfg(test)]
mod tests;
