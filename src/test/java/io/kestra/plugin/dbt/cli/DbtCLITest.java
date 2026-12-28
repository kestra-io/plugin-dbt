package io.kestra.plugin.dbt.cli;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.event.Level;

import com.github.tomakehurst.wiremock.junit5.WireMockTest;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.executions.LogEntry;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.queues.DispatchQueueInterface;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.storages.kv.KVStore;
import io.kestra.core.storages.kv.KVValueAndMetadata;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.runner.Process;
import io.kestra.plugin.dbt.models.RunResult;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;

import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static io.kestra.core.utils.Rethrow.throwConsumer;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
@WireMockTest(httpPort = 28284)
class DbtCLITest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private DispatchQueueInterface<LogEntry> logQueue;

    private static final String FLOW_NAMESPACE = "{{ flow.namespace }}";

    private static final String MANIFEST_KEY = "manifest.json";

    private static final String ALERT_WEBHOOK_URL = "http://localhost:28284/hooks/alert";

    private static final String PROFILES = """
        unit-kestra:
          outputs:
            dev:
              dataset: kestra_unit_test_us
              fixed_retries: 1
              location: US
              method: oauth
              priority: interactive
              project: kestra-unit-test
              threads: 1
              timeout_seconds: 300
              type: bigquery
          target: dev
        """;

    public void copyFolder(Path src, Path dest) throws IOException {
        try (Stream<Path> stream = Files.walk(src)) {
            stream
                .forEach(
                    throwConsumer(
                        source -> Files.copy(
                            source,
                            dest.resolve(src.relativize(source)),
                            REPLACE_EXISTING
                        )
                    )
                );
        }
    }

    @ParameterizedTest
    @EnumSource(DbtCLI.LogFormat.class)
    void run(DbtCLI.LogFormat logFormat) throws Exception {
        DbtCLI execute = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(
                Property.ofValue(PROFILES)
            )
            .logFormat(Property.ofValue(logFormat))
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
            .env(gcpCredentialsEnv())
            .commands(Property.ofValue(List.of("dbt build --select zipcode")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        Path workingDir = runContext.workingDir().path(true);
        copyFolder(Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("project")).getPath()), workingDir);
        createSaFile(workingDir);

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }

    @Test
    void testDbtCliWithStoreManifest_manifestShouldBePresentInKvStore() throws Exception {
        DbtCLI execute = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(
                Property.ofValue(PROFILES)
            )
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
            .env(gcpCredentialsEnv())
            .commands(Property.ofValue(List.of("dbt build --select zipcode")))
            .storeManifest(
                DbtCLI.KvStoreManifest.builder()
                    .key(Property.ofValue(MANIFEST_KEY))
                    .namespace(Property.ofExpression(FLOW_NAMESPACE))
                    .build()
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        Path workingDir = runContext.workingDir().path(true);
        copyFolder(Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("project")).getPath()), workingDir);
        createSaFile(workingDir);

        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
        var namespace = runContext.render(FLOW_NAMESPACE);
        KVStore kvStore = runContext.namespaceKv(namespace);
        assertThat(kvStore.get(MANIFEST_KEY).isPresent(), is(true));
        Map<String, Object> manifestValue = (Map<String, Object>) kvStore.getValue(MANIFEST_KEY).get().value();
        assertThat(((Map<String, Object>) manifestValue.get("metadata")).get("project_name"), is("unit_kestra"));
    }

    @Test
    void testDbtWithLoadManifest_manifestShouldBeLoadedFromKvStore() throws Exception {
        DbtCLI loadManifest = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(Property.ofValue(PROFILES))
            .projectDir(Property.ofValue("unit-kestra"))
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
            .env(gcpCredentialsEnv())
            .commands(Property.ofValue(List.of("dbt build --select zipcode --project-dir unit-kestra")))
            .loadManifest(
                DbtCLI.KvStoreManifest.builder()
                    .key(Property.ofValue(MANIFEST_KEY))
                    .namespace(Property.ofExpression(FLOW_NAMESPACE))
                    .build()
            )
            .build();

        RunContext runContextLoad = TestsUtils.mockRunContext(runContextFactory, loadManifest, Map.of());

        Path workingDir = runContextLoad.workingDir().path(true);
        copyFolder(
            Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("project")).getPath()),
            Path.of(runContextLoad.workingDir().path().toString(), "unit-kestra")
        );
        createSaFile(workingDir);
        String manifestValue = Files.readString(
            Path.of(
                Objects.requireNonNull(this.getClass().getClassLoader().getResource("manifest/manifest.json")).getPath()
            ), StandardCharsets.UTF_8
        );
        var namespace = runContextLoad.render(FLOW_NAMESPACE);
        runContextLoad.namespaceKv(namespace).put(MANIFEST_KEY, new KVValueAndMetadata(null, manifestValue));

        ScriptOutput runOutputLoad = loadManifest.run(runContextLoad);

        assertThat(runOutputLoad.getExitCode(), is(0));
    }

    @Test
    void run_withLoadManifestString_shouldWriteJsonObjectManifest() throws Exception {
        var task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .projectDir(Property.ofValue("unit-kestra"))
            .commands(
                Property.ofValue(
                    List.of(
                        "head -c 1 unit-kestra/target/manifest.json | grep -qx '{'"
                    )
                )
            )
            .loadManifest(
                DbtCLI.KvStoreManifest.builder()
                    .key(Property.ofValue(MANIFEST_KEY))
                    .namespace(Property.ofExpression(FLOW_NAMESPACE))
                    .build()
            )
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var manifest = Files.readString(
            Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("manifest/manifest.json")).getPath()),
            StandardCharsets.UTF_8
        );
        var namespace = runContext.render(FLOW_NAMESPACE);
        runContext.namespaceKv(namespace).put(MANIFEST_KEY, new KVValueAndMetadata(null, manifest));

        var runOutput = task.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }

    @Test
    void run_withWarning_shouldReturnWarningState() throws Exception {
        DbtCLI execute = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(Property.ofValue(PROFILES))
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
            .env(gcpCredentialsEnv())
            .commands(
                Property.ofValue(
                    List.of(
                        "dbt deps",
                        "dbt run-operation emit_warning_log"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        Path workingDir = runContext.workingDir().path(true);
        copyFolder(Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("project")).getPath()), workingDir);
        createSaFile(workingDir);

        DbtCLI.Output runOutput = execute.run(runContext);

        assertThat("dbt command should succeed with exit code 0", runOutput.getExitCode(), is(0));
        assertThat("warningDetected flag should be true", runOutput.isWarningDetected(), is(true));
        assertThat("finalState should be present", runOutput.finalState().isPresent(), is(true));
        assertThat("finalState should be WARNING", runOutput.finalState().get(), is(State.Type.WARNING));
    }

    // The task runner adds its own variables to this map, so it has to be mutable.
    private static Property<Map<String, String>> gcpCredentialsEnv() {
        return Property.ofValue(new HashMap<>(Map.of("GOOGLE_APPLICATION_CREDENTIALS", "sa.json")));
    }

    private void createSaFile(Path workingDir) throws IOException {
        String credentialsPath = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
        Assumptions.assumeTrue(credentialsPath != null && !credentialsPath.isBlank(), "GOOGLE_APPLICATION_CREDENTIALS is not set");

        Path credFile = Path.of(credentialsPath);
        Assumptions.assumeTrue(
            Files.exists(credFile) && Files.size(credFile) > 0,
            "GOOGLE_APPLICATION_CREDENTIALS file does not exist or is empty"
        );
        Files.copy(credFile, workingDir.resolve("sa.json"));
    }

    @Test
    void run_withFailure_shouldCaptureRunResults() throws Exception {
        DbtCLI execute = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(Property.ofValue(PROFILES))
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
            .env(gcpCredentialsEnv())
            .commands(
                Property.ofValue(
                    List.of(
                        "dbt deps",
                        "mkdir -p models",
                        "echo 'SELECT * FROM definitely_non_existent_table_12345' > models/failing_test_model.sql",
                        "dbt run --select failing_test_model"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());

        Path workingDir = runContext.workingDir().path(true);
        copyFolder(Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("project")).getPath()), workingDir);
        createSaFile(workingDir);

        RunnableTaskException exception = assertThrows(RunnableTaskException.class, () ->
        {
            execute.run(runContext);
        });

        DbtCLI.Output output = (DbtCLI.Output) exception.getOutput();

        assertThat(output.getExitCode(), is(not(0)));
        assertThat(output.getOutputFiles(), is(notNullValue()));
        assertThat(
            "run_results.json should be captured on failure",
            output.getOutputFiles(), hasKey("run_results.json")
        );
    }

    @Test
    void run_withFusionEngine_shouldUseFusionImage() throws Exception {
        DbtCLI execute = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(Property.ofValue(PROFILES))
            .engine(Property.ofValue(DbtCLI.Engine.FUSION))
            .commands(Property.ofValue(List.of("dbt --version")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, execute, Map.of());
        ScriptOutput runOutput = execute.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }

    @Test
    void run_withAlertWebhookAndWarning_shouldAlertWebhookWithoutChangingTaskState() throws Exception {
        stubFor(post(urlEqualTo("/hooks/alert")).willReturn(ok()));

        var warnLine = "{\"info\":{\"level\":\"warn\",\"ts\":\"2024-01-01T00:00:00Z\",\"thread\":null,"
            + "\"name\":\"DeprecatedModel\",\"msg\":\"Deprecation warning\"},"
            + "\"data\":{\"node_info\":{\"unique_id\":\"model.my_project.my_model\"}}}";

        DbtCLI task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .alertWebhook(
                DbtCLI.AlertWebhook.builder()
                    .url(Property.ofValue(ALERT_WEBHOOK_URL))
                    .build()
            )
            .commands(Property.ofValue(List.of("echo '" + warnLine + "'")))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        DbtCLI.Output output = task.run(runContext);

        // same outcome as the no-webhook happy path: alerting never changes the task's own state
        assertThat(output.getExitCode(), is(0));
        assertThat(output.isWarningDetected(), is(true));
        assertThat(output.finalState().isPresent(), is(true));
        assertThat(output.finalState().get(), is(State.Type.WARNING));

        verify(
            1,
            postRequestedFor(urlEqualTo("/hooks/alert"))
                .withRequestBody(matchingJsonPath("$.level", equalTo("warn")))
                .withRequestBody(matchingJsonPath("$.node", equalTo("model.my_project.my_model")))
        );
    }

    @Test
    void run_withAlertWebhookAndFailingCommand_shouldAlertWebhookAndStillFail() throws Exception {
        stubFor(post(urlEqualTo("/hooks/alert")).willReturn(ok()));

        var errorLine = "{\"info\":{\"level\":\"error\",\"ts\":\"2024-01-01T00:00:00Z\",\"thread\":null,"
            + "\"name\":\"CompilationError\",\"msg\":\"Model failed to compile\"},"
            + "\"data\":{\"node_info\":{\"unique_id\":\"model.my_project.failing_model\"}}}";

        DbtCLI task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .alertWebhook(
                DbtCLI.AlertWebhook.builder()
                    .url(Property.ofValue(ALERT_WEBHOOK_URL))
                    .build()
            )
            .commands(
                Property.ofValue(
                    List.of(
                        "echo '" + errorLine + "'",
                        "exit 1"
                    )
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        // same outcome as the no-webhook path: a failing command still surfaces as RunnableTaskException,
        // proving the alerter is closed from the exception path's `finally`, not just the success path
        RunnableTaskException exception = assertThrows(RunnableTaskException.class, () -> task.run(runContext));
        DbtCLI.Output output = (DbtCLI.Output) exception.getOutput();
        assertThat(output.getExitCode(), is(not(0)));

        verify(
            1,
            postRequestedFor(urlEqualTo("/hooks/alert"))
                .withRequestBody(matchingJsonPath("$.level", equalTo("error")))
                .withRequestBody(matchingJsonPath("$.node", equalTo("model.my_project.failing_model")))
        );
    }

    @Test
    void run_withOutputMarker_shouldPopulateVars() throws Exception {
        DbtCLI task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .commands(
                Property.ofValue(
                    List.of("echo '::{\"outputs\":{\"some_value\":\"hello\"}}::'")
                )
            )
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        DbtCLI.Output output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertThat(output.getVars(), is(notNullValue()));
        assertThat(output.getVars(), hasEntry("some_value", "hello"));
    }

    @Test
    void run_withOutputFilesMatchingDbtArtifacts_shouldStillParseThem() throws Exception {
        var task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .projectDir(Property.ofValue("dbt"))
            .commands(Property.ofValue(List.of("echo 'dbt build finished'")))
            .outputFiles(Property.ofValue(List.of("**/*.json")))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyFolder(
            Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("captured-artifacts")).getPath()),
            Files.createDirectories(runContext.workingDir().path(true).resolve("dbt/target"))
        );

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertThat(
            output.getOutputFiles(), allOf(
                hasKey("dbt/target/manifest.json"),
                hasKey("dbt/target/run_results.json"),
                hasKey("manifest.json"),
                hasKey("run_results.json")
            )
        );
        assertThat(runContext.dynamicWorkerResults(), hasSize(1));
        assertThat(runContext.dynamicWorkerResults().getFirst().getTaskRun().getTaskId(), is("model.analytics.stg_orders"));

        assertThat(output.getGraphSummary().getNodes(), is(1));
        assertThat(output.getGraphSummary().getByStatus(), is(Map.of("success", 1)));
        // compiled SQL stays off unless outputCompiledSql is set
        assertThat(output.getCompiledSqlEnabled(), is(false));
        try (var graph = runContext.storage().getFile(output.getGraph())) {
            var node = JacksonMapper.ofJson().readTree(graph).path("nodes").path(0);
            assertThat(node.path("uniqueId").asText(), is("model.analytics.stg_orders"));
            assertThat(node.path("status").asText(), is("success"));
        }
    }

    @Test
    void run_withFailureAndRunResultsParsingOff_shouldStillOutputTheGraphWithRunStatuses() throws Exception {
        var task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .projectDir(Property.ofValue("dbt"))
            .parseRunResults(Property.ofValue(false))
            .commands(Property.ofValue(List.of("exit 1")))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyFolder(
            Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("captured-artifacts")).getPath()),
            Files.createDirectories(runContext.workingDir().path(true).resolve("dbt/target"))
        );

        var exception = assertThrows(RunnableTaskException.class, () -> task.run(runContext));
        var output = (DbtCLI.Output) exception.getOutput();

        assertThat(output.getGraph(), notNullValue());
        assertThat(output.getGraphSummary().getByStatus(), is(Map.of("success", 1)));
    }

    @Test
    void run_withProjectDir_shouldInjectProjectDirFlag() throws Exception {
        DbtCLI task = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .projectDir(Property.ofValue("unit-kestra"))
            .commands(Property.ofValue(List.of("dbt build")))
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
            .env(gcpCredentialsEnv())
            .profiles(Property.ofValue(PROFILES))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        Path workingDir = runContext.workingDir().path(true);
        Path projectDir = workingDir.resolve("unit-kestra");
        Files.createDirectories(projectDir);

        copyFolder(Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource("project")).getPath()), projectDir);

        createSaFile(workingDir);

        var runOutput = task.run(runContext);

        assertThat(runOutput.getExitCode(), is(0));
    }

    @Test
    void withLoggedStatuses_shouldFillNodesAnEarlierCommandRan() {
        // `dbt seed`, `dbt run`, `dbt test`: run_results.json only holds the last command's tests
        var lastCommand = RunResult.builder()
            .results(List.of(RunResult.Result.builder().uniqueId("test.shop.unique_orders_id").status("pass").build()))
            .build();
        var logged = Map.of(
            "seed.shop.raw_orders", "success",
            "model.shop.orders", "error",
            "test.shop.unique_orders_id", "fail"
        );

        var merged = DbtCLI.withLoggedStatuses(lastCommand, logged);

        var statuses = merged.getResults().stream().collect(Collectors.toMap(RunResult.Result::getUniqueId, RunResult.Result::getStatus));
        // run_results.json stays the source of truth for the nodes it has
        assertThat(statuses, is(Map.of("seed.shop.raw_orders", "success", "model.shop.orders", "error", "test.shop.unique_orders_id", "pass")));
        assertThat(DbtCLI.withLoggedStatuses(lastCommand, Map.of()), is(lastCommand));
    }

    private static final String SOURCES = "{\"results\":[{\"unique_id\":\"source.shop.raw.orders\",\"status\":\"pass\"}]}";

    // A shell function stands in for dbt so these tests need neither dbt nor a warehouse.
    private static final String FAKE_DBT = "dbt() { echo \"$*\" >> dbt_calls.txt; env | grep '^DBT_' >> dbt_env.txt || true; }";

    private static final Property<List<String>> FAKE_DBT_BEFORE = Property.ofValue(List.of(FAKE_DBT));

    private static DbtCLI.KvStoreManifest kv(String key) {
        return DbtCLI.KvStoreManifest.builder()
            .key(Property.ofValue(key))
            .namespace(Property.ofExpression(FLOW_NAMESPACE))
            .build();
    }

    @Test
    void run_withShellSyntaxInProjectDir_shouldPassItAsLiteralArgument() throws Exception {
        var projectDir = "p$(touch marker);`touch marker`;'q";
        var task = processTask("dbt run")
            .projectDir(Property.ofValue(projectDir))
            .beforeCommands(
                Property.ofValue(
                    List.of(
                        "mkdir -p shim && printf '#!/bin/sh\\nfor a in \"$@\"; do printf \"%%s\\\\n\" \"$a\"; done > \"$(dirname \"$0\")/../args.txt\"\\n' > shim/dbt && chmod +x shim/dbt",
                        "export PATH=\"$PWD/shim:$PATH\""
                    )
                )
            )
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var output = task.run(runContext);

        var workingDir = runContext.workingDir().path();
        assertThat(output.getExitCode(), is(0));
        assertThat(Files.exists(workingDir.resolve("marker")), is(false));
        var args = Files.readAllLines(workingDir.resolve("args.txt"));
        assertThat(args.get(args.indexOf("--project-dir") + 1), is(projectDir));
    }

    private static DbtCLI.DbtCLIBuilder<?, ?> processTask(String... commands) {
        return DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .commands(Property.ofValue(List.of(commands)));
    }

    private KVStore kvStore(RunContext runContext) throws Exception {
        return runContext.namespaceKv(runContext.render(FLOW_NAMESPACE));
    }

    private List<LogEntry> captureLogs() {
        List<LogEntry> logs = new CopyOnWriteArrayList<>();
        logQueue.addListener(logs::add);
        return logs;
    }

    @Test
    void run_withStoreSources_shouldStoreSourcesAfterSuccess() throws Exception {
        var key = IdUtils.create() + "_sources.json";
        var task = processTask("mkdir -p target", "echo '" + SOURCES + "' > target/sources.json")
            .storeSources(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        var stored = (Map<String, Object>) kvStore(runContext).getValue(key).orElseThrow().value();
        assertThat(((List<Map<String, Object>>) stored.get("results")).getFirst().get("status"), is("pass"));
    }

    @Test
    void run_withStoreSourcesAndFailure_shouldNotStoreSources() throws Exception {
        var key = IdUtils.create() + "_sources.json";
        var task = processTask("mkdir -p target", "echo '" + SOURCES + "' > target/sources.json", "exit 1")
            .storeSources(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var logs = captureLogs();

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(kvStore(runContext).get(key).isPresent(), is(false));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("Run failed: `sources.json` not stored"));
        assertThat(logs.stream().anyMatch(l -> l.getMessage().contains("Run failed: `sources.json` not stored") && l.getLevel() == Level.INFO), is(true));
    }

    @Test
    void run_withStoreSourcesAndNoSourcesFile_shouldStoreNothingAndLogInfo() throws Exception {
        var key = IdUtils.create() + "_sources.json";
        var task = processTask("echo no freshness run").storeSources(kv(key)).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var logs = captureLogs();

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertThat(kvStore(runContext).get(key).isPresent(), is(false));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("nothing stored for `storeSources`"));
        assertThat(logs.stream().anyMatch(l -> l.getMessage().contains("nothing stored for `storeSources`") && l.getLevel() == Level.INFO), is(true));
    }

    @Test
    void run_withLoadSources_shouldWriteSourcesInStateDirectory() throws Exception {
        var key = IdUtils.create() + "_sources.json";
        var task = processTask("test -f proj/.kestra-state/sources.json", "grep -q source.shop.raw.orders proj/.kestra-state/sources.json", "test ! -e proj/target/sources.json")
            .projectDir(Property.ofValue("proj"))
            .loadSources(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        kvStore(runContext).put(key, new KVValueAndMetadata(null, JacksonMapper.toObject(SOURCES)));

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
    }

    @Test
    void run_withLoadManifest_shouldWriteTargetAndStateDirectory() throws Exception {
        var key = IdUtils.create() + "_manifest.json";
        var manifest = "{\"metadata\":{\"project_name\":\"shop\"},\"nodes\":{},\"sources\":{\"source.shop.raw.orders\":{\"freshness\":{\"error_after\":{\"count\":null}}}}}";
        var task = processTask(
            "test -f proj/target/manifest.json", "cmp proj/target/manifest.json proj/.kestra-state/manifest.json", "grep -q '\"count\":null' proj/.kestra-state/manifest.json"
        )
            .projectDir(Property.ofValue("proj"))
            .loadManifest(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        kvStore(runContext).put(key, new KVValueAndMetadata(null, JacksonMapper.toObject(manifest)));

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
    }

    @Test
    void run_withLoadKeysMissing_shouldWarnAndNotFail() throws Exception {
        var task = processTask("echo ok")
            .loadManifest(kv(IdUtils.create() + "_manifest.json"))
            .loadSources(kv(IdUtils.create() + "_sources.json"))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var logs = captureLogs();

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("`loadSources` has been used"));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("`loadManifest` has been used"));
        assertThat(
            logs.stream().filter(l -> l.getMessage().contains("will fail on this run")).filter(l -> l.getLevel() == Level.WARN).count(),
            is(2L)
        );
    }

    @Test
    void run_withStateProperties_shouldNotChangeCommandsOrEnvironment() throws Exception {
        var commands = new String[] {
            "dbt source freshness",
            "dbt build --select \"state:modified+ source_status:fresher+\" --state .kestra-state"
        };
        var plain = processTask(commands).beforeCommands(FAKE_DBT_BEFORE).build();
        var plainContext = TestsUtils.mockRunContext(runContextFactory, plain, Map.of());
        plain.run(plainContext);

        var manifestKey = IdUtils.create() + "_manifest.json";
        var sourcesKey = IdUtils.create() + "_sources.json";
        var withState = processTask(commands)
            .beforeCommands(FAKE_DBT_BEFORE)
            .loadManifest(kv(manifestKey))
            .loadSources(kv(sourcesKey))
            .storeManifest(kv(manifestKey))
            .storeSources(kv(sourcesKey))
            .build();
        var stateContext = TestsUtils.mockRunContext(runContextFactory, withState, Map.of());
        kvStore(stateContext).put(manifestKey, new KVValueAndMetadata(null, JacksonMapper.toObject("{\"metadata\":{\"project_name\":\"shop\"},\"nodes\":{}}")));
        kvStore(stateContext).put(sourcesKey, new KVValueAndMetadata(null, JacksonMapper.toObject(SOURCES)));
        withState.run(stateContext);

        var plainCalls = Files.readString(plainContext.workingDir().path().resolve("dbt_calls.txt"));
        assertThat(plainCalls, containsString("--state .kestra-state"));
        assertThat(Files.readString(stateContext.workingDir().path().resolve("dbt_calls.txt")), is(plainCalls));
        assertThat(Files.readString(plainContext.workingDir().path().resolve("dbt_env.txt")), is(emptyString()));
        assertThat(Files.readString(stateContext.workingDir().path().resolve("dbt_env.txt")), is(emptyString()));
    }

    @ParameterizedTest
    @ValueSource(strings = { "../..", "../outside", "/tmp/outside" })
    void run_withProjectDirOutsideWorkingDirectory_shouldBeRejected(String projectDir) throws Exception {
        var task = processTask("echo ok").projectDir(Property.ofValue(projectDir)).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));

        assertThat(exception.getMessage(), containsString("`projectDir`"));
    }

    private static final String MANIFEST = "{\"metadata\":{\"project_name\":\"shop\"},\"nodes\":{}}";

    @Test
    void run_withProjectDirSymlinkedOutsideWorkingDirectory_shouldBeRejected() throws Exception {
        var task = processTask("echo ok").projectDir(Property.ofValue("dbt")).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var outside = Files.createTempDirectory("dbt-outside");
        Files.createSymbolicLink(runContext.workingDir().path(true).resolve("dbt"), outside);
        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));

        assertThat(exception.getMessage(), containsString("`projectDir`"));
        try (var files = Files.list(outside)) {
            assertThat(files.count(), is(0L));
        }
    }

    @Test
    void run_withStoreSourcesSymlinkedFile_shouldNotStoreIt() throws Exception {
        var key = IdUtils.create() + "_sources.json";
        var secret = Files.writeString(Files.createTempFile("dbt-outside", ".json"), SOURCES);
        var task = processTask("mkdir -p target", "ln -s '" + secret + "' target/sources.json")
            .storeSources(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var logs = captureLogs();

        task.run(runContext);

        assertThat(kvStore(runContext).get(key).isPresent(), is(false));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("`storeSources` skipped"));
    }

    @Test
    void run_withStoreManifestSymlinkedFile_shouldNotStoreIt() throws Exception {
        var key = IdUtils.create() + "_manifest.json";
        var secret = Files.writeString(Files.createTempFile("dbt-outside", ".json"), MANIFEST);
        var task = processTask("mkdir -p target", "ln -s '" + secret + "' target/manifest.json")
            .storeManifest(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var logs = captureLogs();

        task.run(runContext);

        assertThat(kvStore(runContext).get(key).isPresent(), is(false));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("`storeManifest` skipped"));
    }

    @Test
    void run_withStoreManifest_shouldStoreManifestAfterSuccess() throws Exception {
        var key = IdUtils.create() + "_manifest.json";
        var task = processTask("mkdir -p target", "echo '" + MANIFEST + "' > target/manifest.json")
            .storeManifest(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        task.run(runContext);

        var stored = (Map<String, Object>) kvStore(runContext).getValue(key).orElseThrow().value();
        assertThat(((Map<String, Object>) stored.get("metadata")).get("project_name"), is("shop"));
    }

    @Test
    void run_withStoreManifestAndFailure_shouldNotStoreManifest() throws Exception {
        var key = IdUtils.create() + "_manifest.json";
        var task = processTask("mkdir -p target", "echo '" + MANIFEST + "' > target/manifest.json", "exit 1")
            .storeManifest(kv(key))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var logs = captureLogs();

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(kvStore(runContext).get(key).isPresent(), is(false));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("Run failed: `manifest.json` not stored"));
        assertThat(logs.stream().anyMatch(l -> l.getMessage().contains("Run failed: `manifest.json` not stored") && l.getLevel() == Level.INFO), is(true));
    }

    private static final String FAILED_RUN_RESULTS = """
        {"results":[{"unique_id":"model.shop.a","status":"success","timing":[],"adapter_response":{}},{"unique_id":"model.shop.b","status":"error","timing":[],"adapter_response":{}}]}""";

    /** A `dbt` that logs its arguments, keeps the run_results.json it was given, writes new ones and exits with the given code. */
    private static Property<List<String>> dbtShim(String runResults, int exitCode) {
        var write = runResults == null ? "" : "mkdir -p target; echo '%s' > target/run_results.json; ".formatted(runResults);
        return Property.ofValue(
            List.of("dbt() { echo \"$@\" >> dbt_calls.txt; cp target/run_results.json restored.json 2>/dev/null || true; %sreturn %d; }".formatted(write, exitCode))
        );
    }

    private static DbtCLI durableTask(String runResults, int exitCode, String... commands) {
        return processTask(commands).durable(Property.ofValue(true)).beforeCommands(dbtShim(runResults, exitCode)).build();
    }

    private static String dbtCalls(RunContext runContext) throws IOException {
        return Files.readString(runContext.workingDir().path().resolve("dbt_calls.txt"));
    }

    private static void saveCheckpoint(RunContext runContext) throws Exception {
        var uri = runContext.storage().putFile(new ByteArrayInputStream(FAILED_RUN_RESULTS.getBytes(StandardCharsets.UTF_8)), "saved.json");
        runContext.checkpoints().set(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY, uri.toString());
    }

    @Test
    void run_withDurableAndFailure_shouldSaveRunResults() throws Exception {
        var task = durableTask(FAILED_RUN_RESULTS, 1, "dbt build");
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        var saved = runContext.checkpoints().get(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY).orElseThrow();
        try (var file = runContext.storage().getFile(URI.create(saved))) {
            assertThat(new String(file.readAllBytes(), StandardCharsets.UTF_8).trim(), is(FAILED_RUN_RESULTS));
        }
    }

    @Test
    void run_withDurableAndSavedRunResults_shouldRestoreThemAndRunDbtRetry() throws Exception {
        var task = durableTask(null, 0, "dbt build --select tag:daily --target prod");
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        saveCheckpoint(runContext);

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertThat(dbtCalls(runContext).trim(), is("retry --target prod --log-format json --log-path logs"));
        assertThat(Files.readString(runContext.workingDir().path().resolve("restored.json")), is(FAILED_RUN_RESULTS));
    }

    @Test
    void run_withoutDurable_shouldNeitherSaveNorRestoreRunResults() throws Exception {
        var task = processTask("dbt build").beforeCommands(dbtShim(FAILED_RUN_RESULTS, 1)).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));
        assertThat(runContext.checkpoints().get(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY).isPresent(), is(false));

        saveCheckpoint(runContext);
        assertThrows(RunnableTaskException.class, () -> task.run(runContext));
        assertThat(dbtCalls(runContext), not(containsString("retry")));
    }

    @Test
    void run_withDurableAndSeveralCommands_shouldNotSaveRunResults() throws Exception {
        var task = durableTask(FAILED_RUN_RESULTS, 1, "dbt seed", "dbt run");
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(runContext.checkpoints().get(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY).isPresent(), is(false));
    }

    @Test
    void run_withDurableAndKilledDbt_shouldNotSaveRunResults() throws Exception {
        var task = durableTask(FAILED_RUN_RESULTS, 137, "dbt build");
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(runContext.checkpoints().get(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY).isPresent(), is(false));
    }

    @Test
    void run_withDurableAndRunResultsOfAnEarlierRun_shouldNotSaveThem() throws Exception {
        var task = durableTask(null, 1, "dbt build");
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var target = Files.createDirectories(runContext.workingDir().path(true).resolve("target"));
        Files.writeString(target.resolve("run_results.json"), FAILED_RUN_RESULTS);

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(runContext.checkpoints().get(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY).isPresent(), is(false));
    }

    @Test
    void run_withDurableAndUnreadableRunResults_shouldWarnAndRunTheWholeCommand() throws Exception {
        var task = durableTask(null, 0, "dbt build");
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        runContext.checkpoints().set(DbtCLI.RUN_RESULTS_CHECKPOINT_KEY, "kestra:///missing/run_results.json");
        var logs = captureLogs();

        var output = task.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertThat(dbtCalls(runContext), startsWith("build"));
        TestsUtils.awaitLog(logs, l -> l.getMessage().contains("the whole command runs again"));
    }
}
