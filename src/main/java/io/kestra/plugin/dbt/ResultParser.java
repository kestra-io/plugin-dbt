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
import io.kestra.core.models.assets.AssetsInOut;
import io.kestra.core.models.assets.Custom;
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
import io.kestra.plugin.dbt.assets.DbtExposure;
import io.kestra.plugin.dbt.assets.DbtModel;
import io.kestra.plugin.dbt.assets.DbtSeed;
import io.kestra.plugin.dbt.assets.DbtSnapshot;
import io.kestra.plugin.dbt.assets.DbtTest;
import io.kestra.plugin.dbt.models.Manifest;
import io.kestra.plugin.dbt.models.RunResult;

import static io.kestra.core.utils.Rethrow.throwConsumer;
import static java.lang.Math.max;

public abstract class ResultParser {
    static final protected ObjectMapper MAPPER = JacksonMapper.ofJson(false)
        .setSerializationInclusion(JsonInclude.Include.NON_NULL);

    private static final String RESOURCE_TYPE_MODEL = "model";
    private static final String RESOURCE_TYPE_SEED = "seed";
    private static final String RESOURCE_TYPE_SNAPSHOT = "snapshot";
    private static final String RESOURCE_TYPE_SOURCE = "source";
    private static final String RESOURCE_TYPE_TEST = "test";
    private static final String RESOURCE_TYPE_EXPOSURE = "exposure";

    // dbt node resource types that map to a physical table dbt builds.
    private static final Set<String> PRODUCED_RESOURCE_TYPES = Set.of(RESOURCE_TYPE_MODEL, RESOURCE_TYPE_SEED, RESOURCE_TYPE_SNAPSHOT);

    // Values are strings, not booleans: EventTrigger (kestra-ee) filters asset metadata with only
    // EQUAL_TO/NOT_EQUAL_TO via String.valueOf, so a numeric or boolean status could not be matched.
    private static final String METADATA_TEST_STATUS = "dbtTestStatus";
    private static final String METADATA_TESTS_TOTAL = "dbtTestsTotal";
    private static final String METADATA_TESTS_FAILED = "dbtTestsFailed";
    private static final String TEST_STATUS_FAIL = "fail";
    private static final String TEST_STATUS_WARN = "warn";
    private static final String TEST_STATUS_PASS = "pass";

    // Kept for metadata filters written before the dbt asset types existed.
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

    // dbt commands whose run_results report the tests of the nodes they selected.
    private static final Set<String> TESTING_COMMANDS = Set.of("build", "test", "retry");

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
        var runResult = readRunResultQuietly(runResultsFile);
        var runResultsUnreadable = runResult == null && runResultsFile != null && runResultsFile.exists();
        return parseManifestWithAssets(runContext, file, true, Map.of(), runResult, runResultsUnreadable);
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
        return parseManifestWithAssets(runContext, file, emitLineage, assetMetadata, runResult, false);
    }

    private static ManifestResult parseManifestWithAssets(RunContext runContext, File file, boolean emitLineage, Map<String, Object> assetMetadata, RunResult runResult,
        boolean runResultsUnreadable) throws IOException, IllegalVariableEvaluationException {
        Manifest manifest = null;
        boolean fullyEmitted = true;
        List<String> assetIds = List.of();

        // Asset lineage is metadata about the run, not the run itself. dbt adds fields to the
        // manifest between schema versions, so a manifest this plugin cannot map must not turn a
        // successful dbt run into a failed task. Store the raw file and carry on without assets.
        try {
            manifest = MAPPER.readValue(file, Manifest.class);

            Map<String, ModelAsset> assetNodes = extractAssetNodes(manifest);
            assetIds = assetNodes.values().stream()
                .filter(ModelAsset::produced)
                .map(ModelAsset::assetId)
                .sorted()
                .toList();

            if (emitLineage) {
                Map<String, Map<String, Object>> testMetadata = testStatusMetadata(manifest, runResult);
                Set<String> clearableNodes = runResultsUnreadable ? assetNodes.keySet() : testedNodes(manifest, runResult);
                fullyEmitted = emitAssets(runContext, assetNodes, assetMetadata, testMetadata, clearableNodes);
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
        RunResult result = preParsed != null ? preParsed : MAPPER.readValue(file, RunResult.class);

        // One warning per distinct unknown status, not per node.
        result.getResults()
            .stream()
            .filter(r -> r.getStatus() != null && !r.isKnownStatus())
            .map(RunResult.Result::getStatus)
            .distinct()
            .forEach(status -> runContext.logger().warn("Unknown dbt node status '{}', treated as success", status));

        Map<String, ModelAsset> modelAssets = (manifest == null || !attachAssets) ? Map.of() : extractAssetNodes(manifest);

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

                AssetsInOut assets = assetsFor(r.getUniqueId(), modelAssets);
                TaskRun.TaskRunBuilder taskRunBuilder = TaskRun.builder()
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
                    );
                if (assets != null) {
                    taskRunBuilder.assetEmits(List.of(assets));
                }

                // Register the dynamic taskrun together with its log lines in one call: the run
                // context builds the LogEntry, forcing execution/tenant/namespace/flow from itself,
                // fixing the attempt to 0 and masking secrets (the plugin never builds a LogEntry).
                runContext.dynamicWorkerResult(
                    WorkerTaskResult.builder().taskRun(taskRunBuilder.build()).build(),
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

    private static AssetsInOut assetsFor(String uniqueId, Map<String, ModelAsset> modelAssets) {
        if (uniqueId == null) {
            return null;
        }

        ModelAsset modelAsset = modelAssets.get(uniqueId);
        // A source can resolve here via `dbt source freshness` results and must never be this taskrun's output.
        if (modelAsset == null || !modelAsset.produced()) {
            return null;
        }

        List<AssetIdentifier> inputs = inputIdentifiers(modelAsset, modelAssets);
        List<Asset> outputs = List.of(selfAsset(modelAsset));

        return new AssetsInOut(inputs, outputs);
    }

    /** @return false if any asset failed to emit, so the caller never records a partial emit as complete. */
    private static boolean emitAssets(RunContext runContext, Map<String, ModelAsset> assetNodes, Map<String, Object> assetMetadata, Map<String, Map<String, Object>> testMetadata,
        Set<String> clearableNodes) throws IllegalVariableEvaluationException {
        runContext.logger().info("dbt assets extracted from manifest: {}", assetNodes.size());
        boolean fullyEmitted = true;

        for (Map.Entry<String, ModelAsset> entry : assetNodes.entrySet()) {
            ModelAsset asset = entry.getValue();
            if (!asset.emitted()) {
                continue;
            }
            // A test is emitted only when it ran: unselected or skipped tests keep their last result, and big projects stay cheap.
            if (RESOURCE_TYPE_TEST.equals(asset.resourceType()) && !testMetadata.containsKey(entry.getKey())) {
                continue;
            }

            // Bundle is {parents} -> {this node} only (never children) so each event is self-contained, no cartesian join.
            List<AssetIdentifier> inputs = inputIdentifiers(asset, assetNodes);
            var nodeMetadata = testMetadata.get(entry.getKey());
            if (nodeMetadata == null && clearableNodes.contains(entry.getKey())) {
                nodeMetadata = NO_TEST_METADATA;
            }
            List<Asset> outputs = List.of(selfAsset(asset, assetMetadata, nodeMetadata));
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

    private static Asset selfAsset(ModelAsset asset) {
        return selfAsset(asset, Map.of(), null);
    }

    private static Asset selfAsset(ModelAsset asset, Map<String, Object> assetMetadata, Map<String, Object> nodeMetadata) {
        Map<String, Object> metadata = new HashMap<>(asset.metadata());
        metadata.put(METADATA_RESOURCE_TYPE, asset.resourceType());
        metadata.putAll(assetMetadata);
        if (nodeMetadata != null) {
            metadata.putAll(nodeMetadata);
        }

        return Custom.builder()
            .id(asset.assetId())
            .type(assetType(asset.resourceType()))
            .metadata(metadata)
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
    private static RunResult readRunResultQuietly(File runResultsFile) {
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

            // The test's own id is tallied too, so its DbtTest asset carries its result with the same keys as the model.
            var targets = new ArrayList<>(testTargets(manifest, testNode, result.getUniqueId()));
            targets.add(result.getUniqueId());
            for (var targetId : targets) {
                int[] tally = tallies.computeIfAbsent(targetId, id -> new int[3]);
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

    private static List<AssetIdentifier> inputIdentifiers(ModelAsset modelAsset, Map<String, ModelAsset> modelAssets) {
        if (modelAsset.dependsOn() == null || modelAsset.dependsOn().isEmpty()) {
            return List.of();
        }

        return modelAsset.dependsOn().stream()
            .map(modelAssets::get)
            .filter(Objects::nonNull)
            // The parent's own type, since a typed input retypes the stored asset. A source stays untyped: its table may be another project's DbtModel.
            .map(dep -> new AssetIdentifier(null, null, dep.assetId(), RESOURCE_TYPE_SOURCE.equals(dep.resourceType()) ? null : assetType(dep.resourceType())))
            .toList();
    }

    // Every model, seed, snapshot, test, source and exposure as an asset node keyed by unique_id, deps filtered to nodes in this set.
    private static Map<String, ModelAsset> extractAssetNodes(Manifest manifest) {
        if (manifest == null) {
            return Map.of();
        }

        String system = adapterType(manifest);
        Map<String, ModelAsset> assetNodes = new HashMap<>();

        // Table-producing nodes (models, seeds, snapshots) and tests from `nodes`.
        if (manifest.getNodes() != null) {
            for (Map.Entry<String, Manifest.Node> entry : manifest.getNodes().entrySet()) {
                Manifest.Node node = entry.getValue();
                var resourceType = node == null ? null : lower(node.getResourceType());
                var test = RESOURCE_TYPE_TEST.equals(resourceType);
                if (resourceType == null || (!PRODUCED_RESOURCE_TYPES.contains(resourceType) && !test)) {
                    continue;
                }

                String uniqueId = firstNonBlank(node.getUniqueId(), entry.getKey());
                if (uniqueId == null) {
                    continue;
                }

                String name = firstNonBlank(node.getAlias(), node.getName(), uniqueId);
                // A test is keyed like a model, so its audit schema keeps dev and prod apart.
                var assetId = assetIdFor(node.getDatabase(), node.getSchema(), name, uniqueId);

                // Use parent_map from manifest (the canonical DAG) when available,
                // falling back to node-level depends_on for older manifests.
                List<String> dependsOn;
                // An explicit null entry in a partial manifest falls back to depends_on, as testTargets does.
                if (manifest.getParentMap() != null && manifest.getParentMap().get(uniqueId) != null) {
                    dependsOn = manifest.getParentMap().get(uniqueId);
                } else if (node.getDependsOn() != null && node.getDependsOn().getNodes() != null) {
                    dependsOn = node.getDependsOn().getNodes();
                } else {
                    dependsOn = List.of();
                }

                var metadata = metadataFor(system, node.getDatabase(), node.getSchema(), name);
                if (test && hasValue(node.getColumnName())) {
                    metadata.put("column", node.getColumnName());
                }
                assetNodes.put(uniqueId, new ModelAsset(assetId, metadata, dependsOn, resourceType));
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
                String assetId = assetIdFor(source.getDatabase(), source.getSchema(), name, uniqueId);

                assetNodes.put(uniqueId, new ModelAsset(assetId, metadataFor(system, source.getDatabase(), source.getSchema(), name), List.of(), RESOURCE_TYPE_SOURCE));
            }
        }

        // Exposures (dashboards, ML jobs) live outside the warehouse.
        if (manifest.getExposures() != null) {
            for (var entry : manifest.getExposures().entrySet()) {
                var exposure = entry.getValue();
                var uniqueId = exposure == null ? null : firstNonBlank(exposure.getUniqueId(), entry.getKey());
                if (uniqueId == null) {
                    continue;
                }

                var metadata = metadataFor(system, null, null, firstNonBlank(exposure.getName(), uniqueId));
                if (hasValue(exposure.getLabel())) {
                    metadata.put("label", exposure.getLabel());
                }
                if (hasValue(exposure.getType())) {
                    metadata.put("exposureType", exposure.getType());
                }
                if (hasValue(exposure.getUrl())) {
                    metadata.put("url", exposure.getUrl());
                }
                var dependsOn = exposure.getDependsOn() == null || exposure.getDependsOn().getNodes() == null ? List.<String> of() : exposure.getDependsOn().getNodes();
                // Keyed under its first parent's database and schema, like a test, so dev and prod exposures stay apart.
                var parent = dependsOn.stream().map(assetNodes::get).filter(Objects::nonNull).findFirst().map(ModelAsset::metadata).orElse(Map.of());
                var database = parent.get("database") instanceof String value ? value : null;
                var schema = parent.get("schema") instanceof String value ? value : null;
                assetNodes.put(uniqueId, new ModelAsset(assetIdFor(database, schema, uniqueId, uniqueId), metadata, dependsOn, RESOURCE_TYPE_EXPOSURE));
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
            resolved.put(e.getKey(), new ModelAsset(a.assetId(), a.metadata(), deps, a.resourceType()));
        }

        return resolved;
    }

    private static Map<String, Object> metadataFor(String system, String database, String schema, String name) {
        Map<String, Object> metadata = new HashMap<>();
        if (hasValue(system)) {
            metadata.put("system", system);
        }
        if (hasValue(database)) {
            metadata.put("database", database);
        }
        if (hasValue(schema)) {
            metadata.put("schema", schema);
        }
        if (hasValue(name)) {
            metadata.put("name", name);
        }
        return metadata;
    }

    // Only emitted nodes reach here: sources are never emitted and their inputs stay untyped.
    private static String assetType(String resourceType) {
        return switch (resourceType) {
            case RESOURCE_TYPE_MODEL -> DbtModel.ASSET_TYPE;
            case RESOURCE_TYPE_SEED -> DbtSeed.ASSET_TYPE;
            case RESOURCE_TYPE_SNAPSHOT -> DbtSnapshot.ASSET_TYPE;
            case RESOURCE_TYPE_TEST -> DbtTest.ASSET_TYPE;
            case RESOURCE_TYPE_EXPOSURE -> DbtExposure.ASSET_TYPE;
            default -> throw new IllegalArgumentException("No dbt asset type for resource type '%s'".formatted(resourceType));
        };
    }

    private static String lower(String value) {
        return value == null ? null : value.toLowerCase(Locale.ROOT);
    }

    private static String adapterType(Manifest manifest) {
        if (manifest.getMetadata() == null) {
            return null;
        }
        Object adapterType = manifest.getMetadata().get("adapter_type");
        return adapterType == null ? null : adapterType.toString();
    }

    private static String assetIdFor(String database, String schema, String name, String fallback) {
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

    private static String firstNonBlank(String... values) {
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

    private record ModelAsset(String assetId, Map<String, Object> metadata, List<String> dependsOn, String resourceType) {
        // True for nodes dbt builds (models, seeds, snapshots), not read-only sources.
        boolean produced() {
            return PRODUCED_RESOURCE_TYPES.contains(resourceType);
        }

        // Sources are read, never built, so other tools own them.
        boolean emitted() {
            return !RESOURCE_TYPE_SOURCE.equals(resourceType);
        }
    }
}
