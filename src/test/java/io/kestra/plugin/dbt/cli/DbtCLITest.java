package io.kestra.plugin.dbt.cli;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.github.tomakehurst.wiremock.junit5.WireMockTest;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.assets.Asset;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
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

    private static final String FLOW_NAMESPACE = "{{ flow.namespace }}";

    private static final String MANIFEST_KEY = "manifest.json";

    private static final String ALERT_WEBHOOK_URL = "http://localhost:28284/hooks/alert";

    private static final String CARTS_PROFILES = """
        carts:
          target: prod
          outputs:
            prod:
              type: postgres
              host: pg.internal
              port: 5432
              dbname: analytics
        """;

    private static final String PROFILES = """
        unit-kestra:
          outputs:
            dev:
              dataset: kestra_unit_test_us
              fixed_retries: 1
              location: US
              method: service-account
              priority: interactive
              project: kestra-unit-test
              threads: 1
              timeout_seconds: 300
              type: bigquery
              keyfile: sa.json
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

    private void createSaFile(Path workingDir) throws IOException {
        String credentialsPath = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
        String encodedServiceAccount = System.getenv("GOOGLE_SERVICE_ACCOUNT");

        Path workingDirSa = workingDir.resolve("sa.json");

        if (credentialsPath != null && !credentialsPath.isBlank()) {
            Path credFile = Path.of(credentialsPath);
            Assumptions.assumeTrue(
                Files.exists(credFile) && Files.size(credFile) > 0,
                "GOOGLE_APPLICATION_CREDENTIALS file does not exist or is empty"
            );
            Files.copy(credFile, workingDirSa);
            return;
        }

        Assumptions.assumeTrue(
            encodedServiceAccount != null && !encodedServiceAccount.isBlank(),
            "GOOGLE_APPLICATION_CREDENTIALS or GOOGLE_SERVICE_ACCOUNT must be set"
        );

        byte[] decoded;
        try {
            decoded = Base64.getDecoder().decode(encodedServiceAccount.getBytes());
        } catch (IllegalArgumentException e) {
            Assumptions.abort("GOOGLE_SERVICE_ACCOUNT is not valid Base64: " + e.getMessage());
            return;
        }
        try (var inputStream = new ByteArrayInputStream(decoded)) {
            Files.copy(inputStream, workingDirSa);
        }
    }

    @Test
    void run_withFailure_shouldCaptureRunResults() throws Exception {
        DbtCLI execute = DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .profiles(Property.ofValue(PROFILES))
            .containerImage(Property.ofValue("ghcr.io/kestra-io/dbt-bigquery:latest"))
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

    @Test
    void shouldScopeTheTablesByTheProfileDeliveredThroughInputFiles() throws Exception {
        var task = fakeDbt(List.of("dbt build"))
            .inputFiles(Map.of("profiles.yml", CARTS_PROFILES))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyCartsArtifacts(runContext, "target", "run_results-carts-build.json");

        task.run(runContext);

        assertThat(tableIds(runContext), containsInAnyOrder("postgres:pg.internal:analytics.marts.orders", "postgres:pg.internal:analytics.marts.payments"));
    }

    @Test
    void shouldScopeTheTablesByTheProfileAtTheRootWhenTheProjectIsInASubdirectory() throws Exception {
        var task = fakeDbt(List.of("dbt build"))
            .projectDir(Property.ofValue("dbt"))
            .inputFiles(Map.of("profiles.yml", CARTS_PROFILES))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyCartsArtifacts(runContext, "dbt/target", "run_results-carts-build.json");

        task.run(runContext);

        assertThat(tableIds(runContext), containsInAnyOrder("postgres:pg.internal:analytics.marts.orders", "postgres:pg.internal:analytics.marts.payments"));
    }

    @Test
    void shouldRecordTheTablesOfEveryCommandWhenSeveralCommandsRan() throws Exception {
        var task = fakeDbt(List.of("dbt seed", "dbt run", "dbt test")).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyCartsArtifacts(runContext, "target", "run_results-carts-test.json");

        task.run(runContext);

        assertThat(tableIds(runContext), containsInAnyOrder("analytics.marts.orders", "analytics.marts.payments"));
    }

    @Test
    void shouldNotRecordAModelThatFailedWhenSeveralCommandsRan() throws Exception {
        var task = fakeDbt(List.of("dbt seed", "dbt run")).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyCartsArtifacts(runContext, "target", "run_results-carts-run-error.json");

        task.run(runContext);

        assertThat(tableIds(runContext), contains("analytics.marts.payments"));
    }

    @Test
    void shouldRecordOnlyTheTablesRunResultsReportBuiltWhenAnEarlierCommandFailed() throws Exception {
        var task = fakeDbt(List.of("dbt seed", "dbt run"))
            .beforeCommands(Property.ofValue(List.of("dbt() { return 1; }")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyCartsArtifacts(runContext, "target", "run_results-carts-seed-error.json");

        assertThrows(RunnableTaskException.class, () -> task.run(runContext));

        assertThat(tableIds(runContext), empty());
    }

    @Test
    void shouldRecordNoTableWhenTheOnlyCommandWritingRunResultsBuiltNothing() throws Exception {
        var task = fakeDbt(List.of("dbt deps", "dbt test")).build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        copyCartsArtifacts(runContext, "target", "run_results-carts-test.json");

        task.run(runContext);

        assertThat(tableIds(runContext), empty());
    }

    private static DbtCLI.DbtCLIBuilder<?, ?> fakeDbt(List<String> commands) {
        return DbtCLI.builder()
            .id(IdUtils.create())
            .type(DbtCLI.class.getName())
            .taskRunner(Process.instance())
            .beforeCommands(Property.ofValue(List.of("dbt() { :; }")))
            .commands(Property.ofValue(commands));
    }

    private void copyCartsArtifacts(RunContext runContext, String targetDirectory, String runResults) throws IOException {
        Path target = Files.createDirectories(runContext.workingDir().path(true).resolve(targetDirectory));
        Files.copy(resource("assets/manifest-carts.json"), target.resolve("manifest.json"), REPLACE_EXISTING);
        Files.copy(resource("assets/" + runResults), target.resolve("run_results.json"), REPLACE_EXISTING);
    }

    private Path resource(String name) {
        return Path.of(Objects.requireNonNull(this.getClass().getClassLoader().getResource(name)).getPath());
    }

    private static List<String> tableIds(RunContext runContext) throws Exception {
        return runContext.assets().emitted().stream()
            .flatMap(emit -> emit.outputs().stream())
            .filter(asset -> "io.kestra.plugin.ee.assets.Table".equals(asset.getType()))
            .map(Asset::getId)
            .toList();
    }
}
