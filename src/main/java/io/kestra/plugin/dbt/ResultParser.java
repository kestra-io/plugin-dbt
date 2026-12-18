package io.kestra.plugin.dbt;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

import org.slf4j.event.Level;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.assets.Asset;
import io.kestra.core.models.assets.AssetIdentifier;
import io.kestra.core.models.assets.AssetRelationRef;
import io.kestra.core.models.assets.Custom;
import io.kestra.core.models.assets.DatabaseLocator;
import io.kestra.core.models.executions.TaskRun;
import io.kestra.core.models.executions.TaskRunAttempt;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.models.flows.State;
import io.kestra.core.queues.QueueException;
import io.kestra.core.runners.AssetEmit;
import io.kestra.core.runners.DynamicTaskRunLog;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.WorkerTaskResult;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.ListUtils;
import io.kestra.plugin.dbt.assets.TableScope;
import io.kestra.plugin.dbt.models.Manifest;
import io.kestra.plugin.dbt.models.RunResult;

import static io.kestra.core.utils.Rethrow.throwConsumer;
import static java.lang.Math.max;

public abstract class ResultParser {
    static final protected ObjectMapper MAPPER = JacksonMapper.ofJson(false)
        .setSerializationInclusion(JsonInclude.Include.NON_NULL);

    private static final String TABLE_ASSET_TYPE = "io.kestra.plugin.ee.assets.Table";
    private static final String DBT_PROJECT_ASSET_TYPE = "io.kestra.plugin.ee.assets.DbtProject";
    private static final String MANAGED_BY_ROLE = "managedBy";
    private static final String TOOLS_METADATA_KEY = Asset.SYSTEM_METADATA_PREFIX + "tools";
    private static final String TOOL_NAME = "dbt";
    // How system.tools spells the platform of a table, as other plugins list it on the same assets.
    private static final Map<String, String> PLATFORMS = Map.ofEntries(
        Map.entry("bigquery", "BigQuery"),
        Map.entry("clickhouse", "ClickHouse"),
        Map.entry("databricks", "Databricks"),
        Map.entry("duckdb", "DuckDB"),
        Map.entry("mysql", "MySQL"),
        Map.entry("postgres", "PostgreSQL"),
        Map.entry("redshift", "Redshift"),
        Map.entry("snowflake", "Snowflake"),
        Map.entry("sqlserver", "SQL Server"),
        Map.entry("trino", "Trino")
    );
    private static final String METADATA_UNIQUE_ID = "dbt.uniqueId";
    private static final String METADATA_MATERIALIZED = "dbt.materialized";
    private static final String MATERIALIZED_EPHEMERAL = "ephemeral";
    private static final String RESOURCE_TYPE_MODEL = "model";
    private static final String RESOURCE_TYPE_SEED = "seed";
    private static final String RESOURCE_TYPE_SNAPSHOT = "snapshot";
    static final String RESOURCE_TYPE_SOURCE = "source";
    private static final String RESOURCE_TYPE_TEST = "test";

    // dbt node resource types that map to a physical table dbt builds.
    static final Set<String> PRODUCED_RESOURCE_TYPES = Set.of(RESOURCE_TYPE_MODEL, RESOURCE_TYPE_SEED, RESOURCE_TYPE_SNAPSHOT);

    // Values are strings, not booleans: EventTrigger (kestra-ee) filters asset metadata with only
    // EQUAL_TO/NOT_EQUAL_TO via String.valueOf, so a numeric or boolean status could not be matched.
    private static final String METADATA_TEST_STATUS = "dbtTestStatus";
    private static final String METADATA_TESTS_TOTAL = "dbtTestsTotal";
    private static final String METADATA_TESTS_FAILED = "dbtTestsFailed";
    private static final String TEST_STATUS_FAIL = "fail";
    private static final String TEST_STATUS_WARN = "warn";
    private static final String TEST_STATUS_PASS = "pass";

    // Tells a seed from a model, since every node shares the Table asset type.
    private static final String METADATA_RESOURCE_TYPE = "dbtResourceType";

    // Asset metadata merges, and only an explicit null removes a key, so "no tests" must be sent as nulls.
    private static final Map<String, Object> NO_TEST_METADATA;

    static {
        var noTestMetadata = new HashMap<String, Object>();
        noTestMetadata.put(METADATA_TEST_STATUS, null);
        noTestMetadata.put(METADATA_TESTS_TOTAL, null);
        noTestMetadata.put(METADATA_TESTS_FAILED, null);
        NO_TEST_METADATA = Collections.unmodifiableMap(noTestMetadata);
    }

    private static final Set<State.Type> BUILT_STATES = Set.of(State.Type.SUCCESS, State.Type.WARNING);

    // dbt commands whose run_results report the tests of the nodes they selected.
    private static final Set<String> TESTING_COMMANDS = Set.of("build", "test", "retry");

    // dbt commands that write the tables of the nodes they report: compile or docs generate report every selected model a success without building anything.
    private static final Set<String> BUILDING_COMMANDS = Set.of("build", "run", "seed", "snapshot", "retry", "clone");

    /**
     * @param fullyEmitted false when an emit failed part way, so a caller recording "this run is done" can
     *        tell that the lineage did not fully land.
     * @param assetIds populated whether or not lineage was emitted.
     * @param runResult run_results already parsed while computing test-status metadata (null when
     *        run_results was absent, its parsing was disabled, or it could not be read), so a caller can
     *        feed it into {@link #parseRunResult} instead of reading the same file a second time.
     */
    public record ManifestResult(Manifest manifest, URI uri, boolean fullyEmitted, List<String> assetIds, RunResult runResult) {
    }

    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file) throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, true, Map.of());
    }

    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, boolean emitLineage)
        throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, emitLineage, Map.of());
    }

    /**
     * A caller that has already emitted for this dbt run passes {@code emitLineage} false: the run's
     * artifacts are immutable, so re-emitting only appends identical lineage events. The asset
     * ids come back either way.
     *
     * {@code assetMetadata} is merged into every asset produced, carrying facts the manifest does not know,
     * such as the producing dbt Cloud job's schedule.
     */
    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, boolean emitLineage, Map<String, Object> assetMetadata)
        throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, emitLineage, assetMetadata, (RunResult) null);
    }

    /**
     * Convenience for the common case: default emit/flat-metadata, only carrying test outcomes per model.
     * {@code runResultsFile} is read here (at most once) rather than by the caller, so the parsed
     * {@link RunResult} can ride back on {@link ManifestResult#runResult()} for reuse by {@link #parseRunResult}.
     */
    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, File runResultsFile)
        throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, runResultsFile, true);
    }

    /**
     * {@code parseRunResults} false keeps run_results out of the test metadata and out of the returned
     * {@link ManifestResult#runResult()}, but the file is still read to tell which models were not built,
     * since emitting those as outputs would create assets that never existed.
     */
    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, File runResultsFile, boolean parseRunResults)
        throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, runResultsFile, parseRunResults, TableScope.NONE, true);
    }

    /**
     * @param scope the Database the tables belong to, which their ids start with
     * @param runResultsCoverRun false when the run ran several dbt commands, so run_results lists only the last one's
     *        nodes and every node of the manifest is written but those it reports errored or skipped
     */
    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, File runResultsFile, boolean parseRunResults, TableScope scope,
        boolean runResultsCoverRun) throws IOException, IllegalVariableEvaluationException {
        var parsed = readRunResultQuietly(runResultsFile);
        var runResultsUnreadable = parseRunResults && parsed == null && runResultsFile != null && runResultsFile.exists();
        return parseManifestWithAssets(runContext, file, true, Map.of(), parseRunResults ? parsed : null, parsed, runResultsUnreadable, scope, runResultsCoverRun);
    }

    /**
     * {@code runResult} is already-parsed run_results (from a caller that read the HTTP artifact body
     * itself, for instance), used to compute test-status metadata without re-reading the file. Null when
     * run_results was not produced, its parsing was disabled, or it could not be read/parsed, in which
     * case no test metadata is attached, matching prior behaviour. It rides back unchanged on the
     * returned {@link ManifestResult#runResult()} so the caller can pass it to {@link #parseRunResult}.
     */
    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, boolean emitLineage, Map<String, Object> assetMetadata, RunResult runResult)
        throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, emitLineage, assetMetadata, runResult, runResult);
    }

    /**
     * {@code buildResult} only decides which models were not built and so are not emitted as outputs; it is
     * independent of {@code runResult}, which stays null when run_results parsing is disabled.
     */
    public static ManifestResult parseManifestWithAssets(RunContext runContext, File file, boolean emitLineage, Map<String, Object> assetMetadata, RunResult runResult,
        RunResult buildResult) throws IOException, IllegalVariableEvaluationException {
        return parseManifestWithAssets(runContext, file, emitLineage, assetMetadata, runResult, buildResult, false, TableScope.NONE, true);
    }

    private static ManifestResult parseManifestWithAssets(RunContext runContext, File file, boolean emitLineage, Map<String, Object> assetMetadata, RunResult runResult,
        RunResult buildResult, boolean runResultsUnreadable, TableScope scope, boolean runResultsCoverRun) throws IOException, IllegalVariableEvaluationException {
        Manifest manifest = null;
        boolean fullyEmitted = true;
        List<String> assetIds = List.of();

        // Asset lineage is metadata about the run, not the run itself. dbt adds fields to the
        // manifest between schema versions, so a manifest this plugin cannot map must not turn a
        // successful dbt run into a failed task. Store the raw file and carry on without assets.
        try {
            manifest = MAPPER.readValue(file, Manifest.class);

            Map<String, ModelAsset> assetNodes = extractAssetNodes(manifest, scope);
            assetIds = assetNodes.values().stream()
                .filter(ModelAsset::produced)
                .map(ModelAsset::assetId)
                .sorted()
                .toList();

            if (emitLineage) {
                Map<String, Map<String, Object>> testMetadata = testStatusMetadata(manifest, runResult);
                Set<String> clearableNodes = runResultsUnreadable ? assetNodes.keySet() : testedNodes(manifest, runResult);
                Optional<Set<String>> writtenNodes = runResultsCoverRun
                    ? builtNodes(runContext, buildResult).map(built ->
                    {
                        Set<String> written = new HashSet<>(built);
                        written.addAll(testMetadata.keySet());
                        return written;
                    })
                    : Optional.of(withoutFailedNodes(runContext, assetNodes.keySet(), buildResult));
                fullyEmitted = emitAssets(runContext, assetNodes, projectAsset(runContext, manifest), assetMetadata, testMetadata, clearableNodes, writtenNodes);
            } else {
                runContext.logger().debug("Lineage already emitted for this run, skipping {} assets", assetIds.size());
            }
        } catch (Exception e) {
            manifest = null;
            // Nothing was emitted, so the run must not be recorded as done.
            fullyEmitted = false;
            runContext.logger().warn("Unable to read the dbt manifest, assets will not be emitted. The manifest is still stored as an output file.", e);
        }

        return new ManifestResult(manifest, runContext.storage().putFile(file), fullyEmitted, assetIds, runResult);
    }

    public static URI parseRunResult(RunContext runContext, File file, Manifest manifest) throws IOException, IllegalVariableEvaluationException {
        return parseRunResult(runContext, file, manifest, true);
    }

    /**
     * With {@code attachAssets} false the per-model taskruns are still emitted, without their asset links: a
     * taskrun's assets become lineage events too, so both paths have to be suppressed together.
     */
    public static URI parseRunResult(RunContext runContext, File file, Manifest manifest, boolean attachAssets)
        throws IOException, IllegalVariableEvaluationException {
        return parseRunResult(runContext, file, manifest, attachAssets, null);
    }

    /**
     * {@code preParsed} reuses run_results already parsed elsewhere (e.g. {@link ManifestResult#runResult()},
     * or a caller's own downloaded artifact body), so the file is not deserialized a second time. Null falls
     * back to reading {@code file} here, so a run_results.json that could not be pre-parsed still throws from
     * this read and fails the task exactly as before this parameter existed.
     */
    public static URI parseRunResult(RunContext runContext, File file, Manifest manifest, boolean attachAssets, RunResult preParsed)
        throws IOException, IllegalVariableEvaluationException {
        return parseRunResult(runContext, file, manifest, attachAssets, preParsed, TableScope.NONE, true);
    }

    /**
     * @param scope must be the one the manifest was parsed with, so both writes of a table agree
     * @param runResultsCoverRun as for {@link #parseManifestWithAssets(RunContext, File, File, boolean, TableScope, boolean)}
     */
    public static URI parseRunResult(RunContext runContext, File file, Manifest manifest, boolean attachAssets, RunResult preParsed, TableScope scope,
        boolean runResultsCoverRun) throws IOException, IllegalVariableEvaluationException {
        RunResult result = preParsed != null ? preParsed : MAPPER.readValue(file, RunResult.class);

        // One warning per distinct unknown status, not per node.
        result.getResults()
            .stream()
            .filter(r -> r.getStatus() != null && !r.isKnownStatus())
            .map(RunResult.Result::getStatus)
            .distinct()
            .forEach(status -> runContext.logger().warn("Unknown dbt node status '{}', treated as success", status));

        Map<String, ModelAsset> modelAssets = (manifest == null || !attachAssets) ? Map.of() : extractAssetNodes(manifest, scope);
        String projectId = manifest == null ? null : Optional.ofNullable(projectAsset(runContext, manifest)).map(Asset::getId).orElse(null);
        boolean building = !runResultsCoverRun || isBuildingCommand(result);

        // Emit one dynamic taskrun per dbt model (the UI timeline "bars"), attaching that model's
        // own status/message/failures as logs riding with its taskrun so they render inline under
        // its bar instead of all landing on the parent task root (issue #276).
        result
            .getResults()
            .stream()
            .forEach(throwConsumer(r ->
            {
                ArrayList<State.History> histories = new ArrayList<>();

                // List of status are not safe and can be not present on api calls
                r.getTiming()
                    .stream()
                    .mapToLong(timing -> timing.getStartedAt().toEpochMilli())
                    .min()
                    .ifPresent(value ->
                    {
                        histories.add(
                            new State.History(
                                State.Type.CREATED,
                                Instant.ofEpochMilli(value)
                            )
                        );
                    });

                r.getTiming()
                    .stream()
                    .filter(timing -> timing.getName().equals("execute"))
                    .mapToLong(timing -> timing.getStartedAt().toEpochMilli())
                    .min()
                    .ifPresent(value ->
                    {
                        histories.add(
                            new State.History(
                                State.Type.RUNNING,
                                Instant.ofEpochMilli(value)
                            )
                        );
                    });

                // The terminal date is anchored on dbt's own execution_time rather than the end of the last
                // timing phase. execution_time is the whole cost of the node, while the phases
                // cover only compile and execute, so the phase span understates the node and the Gantt showed
                // every model as near-instantaneous. Never earlier than the last phase ended, so the history
                // cannot invert if the two disagree.
                OptionalLong firstStartedAt = r.getTiming()
                    .stream()
                    .mapToLong(timing -> timing.getStartedAt().toEpochMilli())
                    .min();
                OptionalLong lastCompletedAt = r.getTiming()
                    .stream()
                    .mapToLong(timing -> timing.getCompletedAt().toEpochMilli())
                    .max();

                if (lastCompletedAt.isPresent()) {
                    long terminalAt = lastCompletedAt.getAsLong();

                    if (r.getExecutionTime() != null && firstStartedAt.isPresent()) {
                        long fromExecutionTime = firstStartedAt.getAsLong() + Math.round(r.getExecutionTime() * 1000);
                        terminalAt = max(terminalAt, fromExecutionTime);
                    }

                    histories.add(
                        new State.History(
                            r.state(),
                            Instant.ofEpochMilli(terminalAt)
                        )
                    );
                }

                State state = State.of(
                    r.state(),
                    histories
                );

                if (r.getExecutionTime() != null) {
                    runContext.metric(
                        Timer.of("node.execution.duration", Duration.ofMillis(Math.round(r.getExecutionTime() * 1000)), "node", r.getUniqueId())
                    );
                }

                r.getAdapterResponse()
                    .entrySet()
                    .stream()
                    .map(e ->
                    {
                        return switch (e.getKey()) {
                            case "rows_affected" -> Counter.of("rows.affected", Double.valueOf(e.getValue()));
                            case "bytes_processed" -> Counter.of("bytes.processed", Double.valueOf(e.getValue()));
                            default -> null;
                        };
                    })
                    .filter(Objects::nonNull)
                    .forEach(runContext::metric);

                AssetEmit assets = building ? assetsFor(r.getUniqueId(), modelAssets, projectId, runContext.flowInfo().namespace()) : null;
                TaskRun modelTaskRun = TaskRun.builder()
                    .id(IdUtils.create())
                    .namespace(runContext.render("{{ flow.namespace }}"))
                    .flowId(runContext.render("{{ flow.id }}"))
                    .taskId(r.getUniqueId())
                    .executionId(runContext.render("{{ execution.id }}"))
                    .parentTaskRunId(runContext.render("{{ taskrun.id }}"))
                    .state(state)
                    .attempts(
                        List.of(
                            TaskRunAttempt.builder()
                                .state(state)
                                .build()
                        )
                    )
                    .build();
                if (assets != null && isBuilt(r)) {
                    emitFor(runContext, modelTaskRun, assets);
                }

                // Register the dynamic taskrun together with its log lines in one call: the run
                // context builds the LogEntry, forcing execution/tenant/namespace/flow from itself,
                // fixing the attempt to 0 and masking secrets (the plugin never builds a LogEntry).
                runContext.dynamicWorkerResult(
                    WorkerTaskResult.builder().taskRun(modelTaskRun).build(),
                    modelLogs(r)
                );
            }));

        return runContext.storage().putFile(file);
    }

    /**
     * Build the log lines for a single dbt model, to be attached to that model's dynamic taskrun.
     * A concise summary line (`uniqueId => status`, execution time, and the failure count when any),
     * followed by the model's own message when present (SQL/compile errors, dbt status messages).
     * rows_affected / bytes_processed are intentionally left out — they are already emitted as metrics.
     */
    static List<DynamicTaskRunLog> modelLogs(RunResult.Result r) {
        Level level = switch (r.state()) {
            case FAILED -> Level.ERROR;
            case WARNING -> Level.WARN;
            default -> Level.INFO;
        };

        List<DynamicTaskRunLog> logs = new ArrayList<>();

        StringBuilder summary = new StringBuilder(r.getUniqueId() + " => " + r.getStatus());
        if (r.getExecutionTime() != null) {
            summary.append(String.format(Locale.ROOT, " in %.2fs", r.getExecutionTime()));
        }
        if (r.getFailures() != null && r.getFailures() > 0) {
            summary.append(" (").append(r.getFailures()).append(r.getFailures() == 1 ? " failure)" : " failures)");
        }
        logs.add(new DynamicTaskRunLog(level, summary.toString()));

        if (r.getMessage() != null && !r.getMessage().isBlank()) {
            logs.add(new DynamicTaskRunLog(level, r.getMessage()));
        }

        return logs;
    }

    private static AssetEmit assetsFor(String uniqueId, Map<String, ModelAsset> modelAssets, String projectId, String namespace) {
        if (uniqueId == null) {
            return null;
        }

        ModelAsset modelAsset = modelAssets.get(uniqueId);
        // A source can resolve here via `dbt source freshness` results and must never be this taskrun's output.
        if (modelAsset == null || !modelAsset.produced()) {
            return null;
        }

        List<AssetIdentifier> inputs = inputIdentifiers(modelAsset, modelAssets);
        List<Asset> outputs = List.of(selfAsset(modelAsset, namespace, projectId, Map.of(), null));

        return new AssetEmit(inputs, outputs);
    }

    private static void emitFor(RunContext runContext, TaskRun modelTaskRun, AssetEmit assets) throws IllegalVariableEvaluationException {
        try {
            runContext.assets().emitFor(modelTaskRun, assets);
        } catch (QueueException e) {
            runContext.logger().warn("Unable to emit the assets of dbt node '{}'", modelTaskRun.getTaskId(), e);
        }
    }

    /** @return false if any asset failed to emit, so the caller never records a partial emit as complete. */
    private static boolean emitAssets(RunContext runContext, Map<String, ModelAsset> assetNodes, Asset project, Map<String, Object> assetMetadata,
        Map<String, Map<String, Object>> testMetadata, Set<String> clearableNodes, Optional<Set<String>> builtNodes) throws IllegalVariableEvaluationException {
        runContext.logger().info("dbt assets extracted from manifest: {}", assetNodes.size());
        boolean fullyEmitted = true;
        String projectId = project == null ? null : project.getId();

        if (project != null && builtNodes.map(built -> !built.isEmpty()).orElse(true)) {
            try {
                runContext.assets().emit(new AssetEmit(List.of(), List.of(project)));
            } catch (UnsupportedOperationException e) {
                runContext.logger().debug("Asset emission is not supported in this edition, skipping.");
                return false;
            } catch (QueueException e) {
                fullyEmitted = false;
                runContext.logger().warn("Unable to emit dbt project '{}'", projectId, e);
            }
        }

        for (Map.Entry<String, ModelAsset> entry : assetNodes.entrySet()) {
            ModelAsset asset = entry.getValue();
            if (!asset.produced() || builtNodes.map(built -> !built.contains(entry.getKey())).orElse(false)) {
                continue;
            }

            // Bundle is {parents} -> {this node} only (never children) so each event is self-contained, no cartesian join.
            List<AssetIdentifier> inputs = inputIdentifiers(asset, assetNodes);
            var nodeMetadata = testMetadata.get(entry.getKey());
            if (nodeMetadata == null && clearableNodes.contains(entry.getKey())) {
                nodeMetadata = NO_TEST_METADATA;
            }
            List<Asset> outputs = List.of(selfAsset(asset, runContext.flowInfo().namespace(), projectId, assetMetadata, nodeMetadata));
            try {
                runContext.assets().emit(new AssetEmit(inputs, outputs));
            } catch (UnsupportedOperationException e) {
                // OSS edition or tests where EE assets are not available — silently skip. Reported as an
                // incomplete emit so the caller never claims lineage landed nor records the run as done.
                runContext.logger().debug("Asset emission is not supported in this edition, skipping.");
                return false;
            } catch (QueueException e) {
                // Carry on so one bad asset does not drop the rest, but report back so the caller does not
                // mark the run done and skip the missing ones for good.
                fullyEmitted = false;
                runContext.logger().warn("Unable to emit dbt asset '{}'", asset.assetId(), e);
            }
        }

        return fullyEmitted;
    }

    /**
     * The one builder of a table for both writes of a run, the run's and the model's, so neither drops the parent or
     * the project link the other set: a write without {@code partOf} would remove it.
     */
    private static Asset selfAsset(ModelAsset asset, String namespace, String projectId, Map<String, Object> assetMetadata, Map<String, Object> nodeMetadata) {
        Map<String, Object> metadata = new HashMap<>(asset.metadata());
        metadata.put(METADATA_RESOURCE_TYPE, asset.resourceType());
        metadata.put(METADATA_UNIQUE_ID, asset.uniqueId());
        if (asset.materialized() != null) {
            metadata.put(METADATA_MATERIALIZED, asset.materialized());
        }
        metadata.putAll(assetMetadata);
        if (nodeMetadata != null) {
            metadata.putAll(nodeMetadata);
        }
        metadata.put(TOOLS_METADATA_KEY, tools(asset.metadata().get("system")));

        Asset table = Custom.builder()
            .namespace(namespace)
            .id(asset.assetId())
            .type(TABLE_ASSET_TYPE)
            .metadata(metadata)
            .build();
        if (asset.databaseId() != null) {
            table.withPartOf(new AssetRelationRef(asset.databaseId(), null, null));
        }
        if (projectId != null) {
            table.withRelated(List.of(new AssetRelationRef(projectId, null, MANAGED_BY_ROLE)));
        }
        return table;
    }

    private static List<String> tools(Object adapterType) {
        if (adapterType == null) {
            return List.of(TOOL_NAME);
        }
        String type = adapterType.toString();
        return List.of(PLATFORMS.getOrDefault(type.toLowerCase(Locale.ROOT), type), TOOL_NAME);
    }

    /** The project the run builds, {@code dbt:<namespace>:<project>}; {@code null} when the manifest does not name it. */
    private static Asset projectAsset(RunContext runContext, Manifest manifest) {
        Object name = manifest.getMetadata() == null ? null : manifest.getMetadata().get("project_name");
        if (name == null || name.toString().isBlank()) {
            return null;
        }
        String namespace = runContext.flowInfo().namespace();
        return Custom.builder()
            .namespace(namespace)
            .id("dbt:" + namespace + ":" + name)
            .type(DBT_PROJECT_ASSET_TYPE)
            .displayName(name.toString())
            .metadata(new HashMap<>(Map.of("project", name.toString())))
            .build();
    }

    /**
     * Rolls up run_results test outcomes onto the model(s) each test targets, keyed by unique_id so
     * {@link #emitAssets} can attach them per node. A model absent from the returned map had no
     * *executed* test results (none at all, or every one of them skipped) and gets no metadata,
     * rather than defaulting to "pass". Any failure while walking run_results degrades to "no test
     * metadata" here rather than aborting the caller's whole asset emit.
     */
    private static Map<String, Map<String, Object>> testStatusMetadata(Manifest manifest, RunResult runResult) {
        if (manifest == null || manifest.getNodes() == null || runResult == null || runResult.getResults() == null) {
            return Map.of();
        }

        try {
            return rollUpTestStatus(manifest, runResult);
        } catch (Exception e) {
            return Map.of();
        }
    }

    // The nodes this run built, from run_results: none for a command that builds nothing, else the ones it reports in a
    // built state, a status this plugin does not know counting as built. Empty when there are no run_results, which
    // then say nothing and every node of the manifest is written as before. The caller adds the models the run tested,
    // which are written for their test results.
    private static Optional<Set<String>> builtNodes(RunContext runContext, RunResult runResult) {
        if (runResult == null || runResult.getResults() == null) {
            return Optional.empty();
        }
        if (!isBuildingCommand(runResult)) {
            return Optional.of(Set.of());
        }

        return Optional.of(
            runResult.getResults().stream()
                .filter(result -> result.getUniqueId() != null && isBuilt(result))
                .map(RunResult.Result::getUniqueId)
                .collect(Collectors.toSet())
        );
    }

    // The nodes of the manifest but those run_results reports errored or skipped, for run_results that list only the last of several commands.
    private static Set<String> withoutFailedNodes(RunContext runContext, Set<String> nodes, RunResult runResult) {
        Set<String> written = new HashSet<>(nodes);
        if (runResult != null && runResult.getResults() != null) {
            runResult.getResults().stream()
                .filter(result -> result.getUniqueId() != null && !isBuilt(result))
                .forEach(result -> written.remove(result.getUniqueId()));
        }
        return written;
    }

    // run_results older than dbt 1.0 carry no args: their statuses then decide alone.
    private static boolean isBuildingCommand(RunResult runResult) {
        Object which = runResult == null || runResult.getArgs() == null ? null : runResult.getArgs().get("which");
        return which == null || BUILDING_COMMANDS.contains(String.valueOf(which));
    }

    private static boolean isBuilt(RunResult.Result result) {
        return BUILT_STATES.contains(result.state());
    }

    // Nodes this invocation selected and could have tested. Only these may have stale test metadata cleared:
    // the manifest lists every node, so `dbt build --select x` or `dbt docs generate` must not wipe the rest.
    private static Set<String> testedNodes(Manifest manifest, RunResult runResult) {
        if (manifest == null || manifest.getNodes() == null || runResult == null || runResult.getResults() == null) {
            return Set.of();
        }

        try {
            var which = runResult.getArgs() == null ? null : runResult.getArgs().get("which");
            var ranTests = which != null
                ? TESTING_COMMANDS.contains(String.valueOf(which))
                : runResult.getResults().stream().anyMatch(result -> isTest(manifest.getNodes().get(result.getUniqueId())));
            if (!ranTests) {
                return Set.of();
            }

            return runResult.getResults().stream()
                .map(RunResult.Result::getUniqueId)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        } catch (Exception e) {
            return Set.of();
        }
    }

    private static boolean isTest(Manifest.Node node) {
        return node != null && RESOURCE_TYPE_TEST.equals(lower(node.getResourceType()));
    }

    /** Never throws: {@code runResultsFile} unreadable or malformed is reported as "not parsed" (null), never as an exception. */
    public static RunResult readRunResultQuietly(File runResultsFile) {
        if (runResultsFile == null || !runResultsFile.exists()) {
            return null;
        }

        try {
            return MAPPER.readValue(runResultsFile, RunResult.class);
        } catch (IOException e) {
            return null;
        }
    }

    private static Map<String, Map<String, Object>> rollUpTestStatus(Manifest manifest, RunResult runResult) {
        // Per model unique_id: [executed, failed, warned]. Skipped tests (dbt skips tests downstream
        // of a failed node during `dbt build`) never reach this tally, so a model whose tests were
        // all skipped ends up with no entry at all, same as a model with no tests.
        Map<String, int[]> tallies = new HashMap<>();
        for (RunResult.Result result : runResult.getResults()) {
            if (result.getUniqueId() == null) {
                continue;
            }

            Manifest.Node testNode = manifest.getNodes().get(result.getUniqueId());
            if (!isTest(testNode)) {
                continue;
            }

            // Unknown statuses must not claim a test pass in asset metadata (null still tallies as FAILED).
            if (result.getStatus() != null && !result.isKnownStatus()) {
                continue;
            }

            var state = result.state();
            if (state == State.Type.SKIPPED) {
                continue;
            }

            for (String modelId : testTargets(manifest, testNode, result.getUniqueId())) {
                int[] tally = tallies.computeIfAbsent(modelId, id -> new int[3]);
                tally[0]++;
                if (state == State.Type.FAILED) {
                    tally[1]++;
                } else if (state == State.Type.WARNING) {
                    tally[2]++;
                }
            }
        }

        Map<String, Map<String, Object>> perNode = new HashMap<>();
        tallies.forEach((modelId, tally) ->
        {
            String status = tally[1] > 0 ? TEST_STATUS_FAIL : tally[2] > 0 ? TEST_STATUS_WARN : TEST_STATUS_PASS;
            perNode.put(
                modelId, Map.of(
                    METADATA_TEST_STATUS, status,
                    METADATA_TESTS_TOTAL, tally[0],
                    METADATA_TESTS_FAILED, tally[1]
                )
            );
        });

        return perNode;
    }

    // Same parent_map-first, depends_on-fallback resolution extractAssetNodes uses for model-to-model
    // edges, applied to a test node to find the model(s)/seed(s)/snapshot(s) it targets. A parent_map
    // entry with an explicit null value (rather than a missing key) falls back to depends_on too.
    private static List<String> testTargets(Manifest manifest, Manifest.Node testNode, String uniqueId) {
        if (manifest.getParentMap() != null && manifest.getParentMap().get(uniqueId) != null) {
            return manifest.getParentMap().get(uniqueId);
        }
        if (testNode.getDependsOn() != null && testNode.getDependsOn().getNodes() != null) {
            return testNode.getDependsOn().getNodes();
        }
        return List.of();
    }

    // An ephemeral model builds no table, so the tables it reads are the inputs of the model that uses it.
    private static List<AssetIdentifier> inputIdentifiers(ModelAsset modelAsset, Map<String, ModelAsset> modelAssets) {
        Map<String, AssetIdentifier> inputs = new LinkedHashMap<>();
        Set<String> visited = new HashSet<>();
        Deque<String> pending = new ArrayDeque<>(ListUtils.emptyOnNull(modelAsset.dependsOn()));
        while (!pending.isEmpty()) {
            String uniqueId = pending.poll();
            ModelAsset dependency = modelAssets.get(uniqueId);
            if (dependency == null || !visited.add(uniqueId)) {
                continue;
            }
            if (dependency.ephemeral()) {
                pending.addAll(ListUtils.emptyOnNull(dependency.dependsOn()));
            } else {
                inputs.putIfAbsent(dependency.assetId(), new AssetIdentifier(null, null, dependency.assetId(), TABLE_ASSET_TYPE));
            }
        }
        return List.copyOf(inputs.values());
    }

    // Every model/seed/snapshot/source as an asset node keyed by unique_id, deps filtered to nodes in this set.
    private static Map<String, ModelAsset> extractAssetNodes(Manifest manifest, TableScope scope) {
        if (manifest == null) {
            return Map.of();
        }

        String system = adapterType(manifest);
        Map<String, ModelAsset> assetNodes = new HashMap<>();

        // Table-producing nodes (models, seeds, snapshots) from `nodes`.
        if (manifest.getNodes() != null) {
            for (Map.Entry<String, Manifest.Node> entry : manifest.getNodes().entrySet()) {
                Manifest.Node node = entry.getValue();
                if (node == null || node.getResourceType() == null || !PRODUCED_RESOURCE_TYPES.contains(lower(node.getResourceType()))) {
                    continue;
                }

                String uniqueId = firstNonBlank(node.getUniqueId(), entry.getKey());
                if (uniqueId == null) {
                    continue;
                }

                String name = firstNonBlank(node.getAlias(), node.getName(), uniqueId);
                String databaseId = scope.databaseId(node.getDatabase()).orElse(null);
                String assetId = assetIdFor(databaseId, node.getDatabase(), node.getSchema(), name, uniqueId);
                String materialized = node.getConfig() == null ? null : node.getConfig().getMaterialized();

                // Use parent_map from manifest (the canonical DAG) when available,
                // falling back to node-level depends_on for older manifests.
                List<String> dependsOn;
                if (manifest.getParentMap() != null && manifest.getParentMap().containsKey(uniqueId)) {
                    dependsOn = manifest.getParentMap().get(uniqueId);
                } else if (node.getDependsOn() != null && node.getDependsOn().getNodes() != null) {
                    dependsOn = node.getDependsOn().getNodes();
                } else {
                    dependsOn = List.of();
                }

                assetNodes.put(
                    uniqueId,
                    new ModelAsset(assetId, uniqueId, databaseId, materialized, metadataFor(system, scope, node.getDatabase(), node.getSchema(), name), dependsOn, lower(node.getResourceType()))
                );
            }
        }

        // Sources (raw tables the project reads but does not build). Referenced as parents; no dependencies.
        if (manifest.getSources() != null) {
            for (Map.Entry<String, Manifest.Source> entry : manifest.getSources().entrySet()) {
                Manifest.Source source = entry.getValue();
                if (source == null) {
                    continue;
                }

                String uniqueId = firstNonBlank(source.getUniqueId(), entry.getKey());
                if (uniqueId == null) {
                    continue;
                }

                // The physical table name is `identifier`; fall back to the dbt source name.
                String name = firstNonBlank(source.getIdentifier(), source.getName(), uniqueId);
                String databaseId = scope.databaseId(source.getDatabase()).orElse(null);
                String assetId = assetIdFor(databaseId, source.getDatabase(), source.getSchema(), name, uniqueId);

                assetNodes
                    .put(uniqueId, new ModelAsset(assetId, uniqueId, databaseId, null, metadataFor(system, scope, source.getDatabase(), source.getSchema(), name), List.of(), RESOURCE_TYPE_SOURCE));
            }
        }

        // Keep only dependencies that resolve to a known asset node in this set.
        Map<String, ModelAsset> resolved = new HashMap<>(assetNodes.size());
        for (Map.Entry<String, ModelAsset> e : assetNodes.entrySet()) {
            ModelAsset a = e.getValue();
            List<String> deps = a.dependsOn() == null ? List.of()
                : a.dependsOn().stream()
                    .filter(assetNodes::containsKey)
                    .toList();
            resolved.put(e.getKey(), new ModelAsset(a.assetId(), a.uniqueId(), a.databaseId(), a.materialized(), a.metadata(), deps, a.resourceType()));
        }

        return resolved;
    }

    private static Map<String, Object> metadataFor(String system, TableScope scope, String database, String schema, String name) {
        Map<String, Object> metadata = new HashMap<>();
        if (hasValue(system)) {
            metadata.put("system", system);
        }
        scope.host().ifPresent(host -> metadata.put("host", host));
        scope.port().ifPresent(port -> metadata.put("port", port));
        scope.database(database).ifPresent(value -> metadata.put("database", value));
        if (hasValue(schema)) {
            metadata.put("schema", schema);
        }
        if (hasValue(name)) {
            metadata.put("name", name);
        }
        return metadata;
    }

    static String lower(String value) {
        return value == null ? null : value.toLowerCase(Locale.ROOT);
    }

    private static String adapterType(Manifest manifest) {
        if (manifest.getMetadata() == null) {
            return null;
        }
        Object adapterType = manifest.getMetadata().get("adapter_type");
        return adapterType == null ? null : adapterType.toString();
    }

    private static String assetIdFor(String databaseId, String database, String schema, String name, String fallback) {
        if (databaseId != null && hasValue(schema) && hasValue(name)) {
            return DatabaseLocator.tableId(databaseId, schema, name);
        }
        List<String> parts = new ArrayList<>();
        if (hasValue(database)) {
            parts.add(database);
        }
        if (hasValue(schema)) {
            parts.add(schema);
        }
        if (hasValue(name)) {
            parts.add(name);
        }
        if (!parts.isEmpty()) {
            return String.join(".", parts);
        }
        return fallback;
    }

    static String firstNonBlank(String... values) {
        if (values == null) {
            return null;
        }
        for (String value : values) {
            if (hasValue(value)) {
                return value;
            }
        }
        return null;
    }

    private static boolean hasValue(String value) {
        return value != null && !value.trim().isEmpty();
    }

    /**
     * @param databaseId the Database the table belongs to, {@code null} when unknown
     */
    private record ModelAsset(String assetId, String uniqueId, String databaseId, String materialized, Map<String, Object> metadata, List<String> dependsOn, String resourceType) {
        // True for nodes dbt builds a table for (models, seeds, snapshots), not read-only sources nor ephemeral models.
        boolean produced() {
            return PRODUCED_RESOURCE_TYPES.contains(resourceType) && !ephemeral();
        }

        boolean ephemeral() {
            return MATERIALIZED_EPHEMERAL.equals(materialized);
        }
    }
}
