package io.kestra.plugin.dbt.cli;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.*;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.commons.io.FileUtils;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.exceptions.ResourceExpiredException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.flows.State;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.storages.kv.KVStore;
import io.kestra.core.storages.kv.KVValue;
import io.kestra.core.storages.kv.KVValueAndMetadata;
import io.kestra.plugin.dbt.ModelGraph;
import io.kestra.plugin.dbt.ResultParser;
import io.kestra.plugin.dbt.models.Manifest;
import io.kestra.plugin.dbt.models.RunResult;
import io.kestra.plugin.scripts.exec.AbstractExecScript;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;
import io.kestra.plugin.scripts.exec.scripts.runners.CommandsWrapper;
import io.kestra.plugin.scripts.runner.docker.Docker;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import lombok.extern.jackson.Jacksonized;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Run dbt commands via CLI",
    description = """
        Executes dbt CLI commands in the working directory using a configurable runner or container image so you can orchestrate dbt projects inside a Kestra flow (e.g., rebuild models before downstream loads or data quality checks). Adds `--project-dir` and `--log-format` to dbt commands when applicable, parses run results, and can persist or reload `manifest.json` and `sources.json` from the KV Store.

        With `durable: true`, a task with a single `dbt build`, `run`, `test`, `seed` or `snapshot` command resumes after a failure: the next attempt runs `dbt retry`, which only runs the failed and skipped nodes. The whole command runs again when it uses an option that `dbt retry` may not apply the same way, such as `--defer` or `--state`. With a remote task runner, capture `target/run_results.json` with `outputFiles`. The outputs of a resumed attempt only cover the nodes it ran, and the tables built by the failed attempt must still exist, so do not use it with an in-memory or temporary database."""
)
@Plugin(
    examples = {
        @Example(
            title = "Launch a `dbt build` command on a sample dbt project hosted on GitHub.",
            full = true,
            code = """
                id: dbt_build
                namespace: company.team

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: cloneRepository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-example
                        branch: main

                      - id: dbt-build
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                        commands:
                          - dbt build
                        profiles: |
                          my_dbt_project:
                            outputs:
                              dev:
                                type: duckdb
                                path: ":memory:"
                            target: dev
                """
        ),
        @Example(
            title = "Sync dbt project files from a specific GitHub branch to Kestra's [Namespace Files](https://kestra.io/docs/concepts/namespace-files) and run `dbt build` command. Note that we `exclude` the `profiles.yml` file because the `profiles` is defined in the dbt task directly. This `exclude` pattern is useful if you want to override the `profiles.yml` file by defining it in the dbt task. In this example, the `profiles.yml` was [initially targeting](https://github.com/kestra-io/dbt-example/blob/master/dbt/profiles.yml) a `dev` environment, but we override it to target a `prod` environment.",
            full = true,
            code = """
                id: dbt_build
                namespace: company.team

                tasks:
                  - id: sync
                    type: io.kestra.plugin.git.SyncNamespaceFiles
                    url: https://github.com/kestra-io/dbt-example
                    branch: master
                    namespace: "{{ flow.namespace }}"
                    gitDirectory: dbt
                    dryRun: false

                  - id: dbt_build
                    type: io.kestra.plugin.dbt.cli.DbtCLI
                    containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                    namespaceFiles:
                      enabled: true
                      exclude:
                        - profiles.yml
                    taskRunner:
                      type: io.kestra.plugin.scripts.runner.docker.Docker
                    commands:
                      - dbt build
                    profiles: |
                      my_dbt_project:
                        outputs:
                          prod:
                            type: duckdb
                            path: ":memory:"
                            schema: main
                            threads: 8
                        target: prod
                """
        ),
        @Example(
            title = "Install a custom dbt version and run `dbt deps` and `dbt build` commands. Note how you can also configure the memory limit for the Docker runner. This is useful when you see Zombie processes.",
            full = true,
            code = """
                id: dbt_custom_dependencies
                namespace: company.team

                inputs:
                  - id: dbt_version
                    type: STRING
                    defaults: "dbt-duckdb==1.6.0"

                tasks:
                  - id: git
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-example
                        branch: main

                      - id: dbt
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                          memory:
                            memory: 1GB
                        containerImage: python:3.11-slim
                        beforeCommands:
                          - pip install uv
                          - uv venv --quiet
                          - . .venv/bin/activate --quiet
                          - uv pip install --quiet {{ inputs.dbt_version }}
                        commands:
                          - dbt deps
                          - dbt build
                        profiles: |
                          my_dbt_project:
                            outputs:
                              dev:
                                type: duckdb
                                path: ":memory:"
                                fixed_retries: 1
                                threads: 16
                                timeout_seconds: 300
                            target: dev
                """
        ),
        @Example(
            title = "Clone a [Git repository](https://github.com/kestra-io/dbt-example) and build dbt models. Note that, as the dbt project files are in a separate directory, you need to set the `projectDir` task property and use `--project-dir` in each dbt CLI command.",
            full = true,
            code = """
                id: dwh_and_analytics
                namespace: company.team

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                    - id: clone_repository
                      type: io.kestra.plugin.git.Clone
                      url: https://github.com/kestra-io/dbt-example
                      branch: master

                    - id: dbt_build
                      type: io.kestra.plugin.dbt.cli.DbtCLI
                      taskRunner:
                        type: io.kestra.plugin.scripts.runner.docker.Docker
                      containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                      commands:
                        - dbt deps --target prod
                        - dbt build --target prod
                      projectDir: dbt
                      profiles: |
                        my_dbt_project:
                          outputs:
                            dev:
                              type: duckdb
                              path: dbt.duckdb
                              extensions:
                                - parquet
                              fixed_retries: 1
                              threads: 16
                              timeout_seconds: 300
                            prod:
                              type: duckdb
                              path: dbt2.duckdb
                              extensions:
                                - parquet
                              fixed_retries: 1
                              threads: 16
                              timeout_seconds: 300
                          target: dev
                """
        ),
        @Example(
            title = """
                Clone a [Git repository](https://github.com/kestra-io/dbt-example) and build dbt models using the `--defer` flag. The `loadManifest` property will fetch an existing `manifest.json` and write it to `.kestra-state/`, so `--state .kestra-state` compares against the last stored manifest and runs only the models that have changed since the last run.""",
            full = true,
            code = """
                id: dbt_defer
                namespace: company.team
                inputs:
                  - id: dbt_command
                    type: SELECT
                    defaults: dbt build --target prod
                    values:
                      - dbt build --target prod
                      - dbt build --target prod --select state:modified+ --defer --state .kestra-state

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-example
                        branch: master

                      - id: dbt_build
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                          delete: true
                        containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                        loadManifest:
                          key: manifest.json
                          namespace: "{{ flow.namespace }}"
                        storeManifest:
                          key: manifest.json
                          namespace: "{{ flow.namespace }}"
                        projectDir: dbt
                        commands:
                          - "{{ inputs.dbt_command }}"
                        profiles: |
                          my_dbt_project:
                            outputs:
                              dev:
                                type: duckdb
                                path: ":memory:"
                                fixed_retries: 1
                                threads: 16
                                timeout_seconds: 300
                              prod:
                                type: duckdb
                                path: dbt2.duckdb
                                extensions:
                                  - parquet
                                fixed_retries: 1
                                threads: 16
                                timeout_seconds: 300
                            target: dev
                """
        ),
        @Example(
            title = """
                Rebuild only what changed since the last run. `loadManifest`/`loadSources` write the stored state to `.kestra-state/`, `storeManifest`/`storeSources` save the new state only after a successful run, so a failed model is never recorded as the baseline and is retried next time.

                - First run: pick the bootstrap command. Both selectors fail while nothing is stored yet.
                - Set `projectDir` when the project is not in the working directory. With a remote task runner, capture `dbt/target/manifest.json` and `dbt/target/sources.json` with `outputFiles`: the paths are relative to the working directory, so they include `projectDir`.
                - The KV Store has no compare-and-swap, so concurrent runs overwrite each other: use one key per flow or `concurrency.limit: 1`.
                - Sources need `loaded_at_field` or `loaded_at_query` to count as `fresher`. `updates_on` is ignored.""",
            full = true,
            code = """
                id: dbt_state_aware_build
                namespace: company.team

                concurrency:
                  limit: 1

                inputs:
                  - id: dbt_command
                    type: SELECT
                    defaults: dbt build --target prod
                    values:
                      - dbt build --target prod
                      - 'dbt build --target prod --select "state:modified+ source_status:fresher+" --state .kestra-state'

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-example
                        branch: master

                      - id: dbt_build
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                        containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                        projectDir: dbt
                        loadManifest:
                          namespace: "{{ flow.namespace }}"
                          key: "{{ flow.id }}_manifest.json"
                        loadSources:
                          namespace: "{{ flow.namespace }}"
                          key: "{{ flow.id }}_sources.json"
                        storeManifest:
                          namespace: "{{ flow.namespace }}"
                          key: "{{ flow.id }}_manifest.json"
                        storeSources:
                          namespace: "{{ flow.namespace }}"
                          key: "{{ flow.id }}_sources.json"
                        commands:
                          - dbt source freshness --target prod
                          - "{{ inputs.dbt_command }}"
                        profiles: |
                          my_dbt_project:
                            outputs:
                              prod:
                                type: duckdb
                                path: dbt2.duckdb
                                threads: 4
                            target: prod
                """
        ),
        @Example(
            title = "Run dbt build using the Fusion engine (dbt Core v2.0). The `engine: FUSION` property selects the `ghcr.io/kestra-io/dbt-fusion` image automatically when no `containerImage` is set. Note that `--no-partial-parse` / `--partial-parse` flags are not supported by Fusion and should be omitted from commands. With the `duckdb` adapter, Fusion requires an explicit `database` in the profile (unlike dbt Core, which infers it from the `:memory:` path).",
            full = true,
            code = """
                id: dbt_fusion_build
                namespace: company.team

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-example
                        branch: main

                      - id: dbt_build
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        engine: FUSION
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                        commands:
                          - dbt deps
                          - dbt build
                        profiles: |
                          my_dbt_project:
                            outputs:
                              dev:
                                type: duckdb
                                path: ":memory:"
                                database: memory
                            target: dev
                """
        ),
        @Example(
            title = "Run `dbt build` and show the model graph and each model's compiled SQL in the execution's Artifacts tab. `outputCompiledSql` is off by default because compiled SQL can contain literal `--vars` values.",
            full = true,
            code = """
                id: dbt_model_graph
                namespace: company.team

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/dbt-labs/jaffle_shop_duckdb
                        branch: duckdb

                      - id: dbt_build
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                        outputCompiledSql: true
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                        commands:
                          - dbt build --no-version-check
                        profiles: |
                          jaffle_shop:
                            outputs:
                              dev:
                                type: duckdb
                                path: ":memory:"
                            target: dev
                """
        ),
        @Example(
            title = "Run `dbt build` and get a near-real-time Slack notification for every distinct WARN/ERROR log line, instead of waiting for the task to finish.",
            full = true,
            code = """
                id: dbt_build_with_alerts
                namespace: company.team

                tasks:
                  - id: dbt
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-example
                        branch: main

                      - id: dbt_build
                        type: io.kestra.plugin.dbt.cli.DbtCLI
                        containerImage: ghcr.io/kestra-io/dbt-duckdb:latest
                        taskRunner:
                          type: io.kestra.plugin.scripts.runner.docker.Docker
                        commands:
                          - dbt build
                        alertWebhook:
                          url: "{{ secret('SLACK_WEBHOOK') }}"
                        profiles: |
                          my_dbt_project:
                            outputs:
                              dev:
                                type: duckdb
                                path: ":memory:"
                            target: dev
                """
        ),
        @Example(
            title = "Run `dbt build` and, if it fails, retry only the failed and skipped nodes.",
            full = true,
            code = """
                id: dbt_build_resume
                namespace: company.team

                tasks:
                  - id: dbt_build
                    type: io.kestra.plugin.dbt.cli.DbtCLI
                    containerImage: ghcr.io/kestra-io/dbt-postgres:latest
                    namespaceFiles:
                      enabled: true
                    durable: true
                    retry:
                      type: constant
                      interval: PT1M
                      maxAttempts: 3
                    commands:
                      - dbt build --target prod
                    profiles: |
                      my_dbt_project:
                        outputs:
                          prod:
                            type: postgres
                            host: "{{ secret('POSTGRES_HOST') }}"
                            user: "{{ secret('POSTGRES_USER') }}"
                            password: "{{ secret('POSTGRES_PASSWORD') }}"
                            port: 5432
                            dbname: analytics
                            schema: public
                            threads: 4
                        target: prod
                """
        )
    },
    metrics = {
        @Metric(
            name = "log.stats.success",
            type = Counter.TYPE,
            unit = "records",
            description = "The number of successful log entries parsed from dbt output."
        ),
        @Metric(
            name = "log.stats.warn",
            type = Counter.TYPE,
            unit = "records",
            description = "The number of warning log entries parsed from dbt output."
        ),
        @Metric(
            name = "log.stats.error",
            type = Counter.TYPE,
            unit = "records",
            description = "The number of error log entries parsed from dbt output."
        )
    }
)
public class DbtCLI extends AbstractExecScript implements RunnableTask<DbtCLI.Output> {
    private static final String CORE_IMAGE = "ghcr.io/kestra-io/dbt";
    private static final String FUSION_IMAGE = "ghcr.io/kestra-io/dbt-fusion";
    private static final String STATE_DIR = ".kestra-state";
    private static final String TARGET_DIR = "target";
    static final String RUN_RESULTS_CHECKPOINT_KEY = "dbt.cli.runResults";

    @Schema(
        title = "dbt commands to execute",
        description = "Ordered CLI commands. Lines starting with `dbt` inherit `--project-dir` when `projectDir` is set and append `--log-format` unless `logFormat` is `NONE`."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> commands;

    @Schema(
        title = "Inline dbt profiles.yml",
        description = "Content written to `profiles.yml` in the working directory, overriding any existing file."
    )
    @PluginProperty(group = "source")
    private Property<String> profiles;

    @Schema(
        title = "dbt project directory",
        description = """
            Relative path to the project when it differs from the working directory. Added automatically to dbt commands as `--project-dir`. \
            It must stay inside the task working directory: absolute paths, `..` escapes and symbolic links that resolve outside it are rejected. \
            The value is passed literally: shell syntax such as `~` or `$HOME` is not evaluated."""
    )
    @PluginProperty(group = "connection")
    private Property<String> projectDir;

    @Builder.Default
    @Schema(
        title = "Parse run results",
        description = """
            If true (default), reads `target/run_results.json` to expose durations and warnings in task outputs.
            The parsed artifacts are added to `outputFiles` as `manifest.json` and `run_results.json`, next to any copy an `outputFiles` pattern captured under its own path (for example `dbt/target/manifest.json`)."""
    )
    @PluginProperty(group = "advanced")
    protected Property<Boolean> parseRunResults = Property.ofValue(Boolean.TRUE);

    @Schema(
        title = "Task runner",
        description = "Runner configuration for executing commands. Default is Docker with an empty entrypoint; adjust entrypoint when switching runners."
    )
    @PluginProperty(group = "execution")
    @Builder.Default
    @Valid
    protected TaskRunner<?> taskRunner = Docker.builder()
        .type(Docker.class.getName())
        .entryPoint(new ArrayList<>())
        .build();

    @PluginProperty(group = "execution")
    @Schema(title = "The task runner container image, only used if the task runner is container-based.")
    protected Property<String> containerImage;

    @Schema(
        title = "Store manifest",
        description = """
            Persists `target/manifest.json` to the KV Store under the provided namespace/key. \
            It is stored only when the run succeeds, so a failed run keeps the previous baseline and its failed models are retried next time. \
            A symbolic link is never followed: it is skipped with a warning."""
    )
    @PluginProperty(group = "destination")
    protected KvStoreManifest storeManifest;

    @Schema(
        title = "Load manifest",
        description = """
            Fetches an existing `manifest.json` from the KV Store and writes it to `.kestra-state/manifest.json` and, for backward compatibility, to `target/manifest.json` (both under `projectDir` when set) before running commands. \
            Pass `--state .kestra-state` to dbt so that dbt never reads a state that its own run overwrites. A warning is logged if the key is absent."""
    )
    @PluginProperty(group = "advanced")
    protected KvStoreManifest loadManifest;

    @Schema(
        title = "Store sources",
        description = """
            Persists `target/sources.json`, written by `dbt source freshness`, to the KV Store under the provided namespace/key. \
            It is stored only when the run succeeds, so a failed run keeps the previous baseline. \
            Nothing is stored, and an info line is logged, when the file is absent. \
            With a remote task runner, capture it with `outputFiles`, relative to the working directory (for example `dbt/target/sources.json` when `projectDir` is `dbt`). \
            A symbolic link is never followed: it is skipped with a warning."""
    )
    @PluginProperty(group = "destination")
    protected KvStoreManifest storeSources;

    @Schema(
        title = "Load sources",
        description = """
            Fetches an existing `sources.json` from the KV Store and writes it to `.kestra-state/sources.json` (under `projectDir` when set) before running commands. \
            Pass `--state .kestra-state` to dbt to use it with `source_status:fresher`. A warning is logged if the key is absent."""
    )
    @PluginProperty(group = "advanced")
    protected KvStoreManifest loadSources;

    @Schema(
        title = "dbt log format",
        description = "Adds `--log-format <value>` to dbt commands unless set to `NONE`. Default JSON; supports JSON, DEBUG, TEXT, or NONE."
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<LogFormat> logFormat = Property.ofValue(LogFormat.JSON);

    @Schema(
        title = "dbt engine",
        description = """
            Selects the fallback image when none is set on the task or runner: \
            CORE → `ghcr.io/kestra-io/dbt` (default), FUSION → `ghcr.io/kestra-io/dbt-fusion`.
            When using FUSION (dbt Core v2.0), the `--no-partial-parse` and `--partial-parse` \
            flags are silently ignored and should be omitted from commands."""
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Engine> engine = Property.ofValue(Engine.CORE);

    @Schema(
        title = "Serve compiled SQL",
        description = """
            When true, the Show details drawer and the Artifacts tab show each model's compiled SQL, read on demand from the stored `manifest.json`. Off by default because compiled SQL can embed literal `--vars` values. This only controls the display: `manifest.json` itself stays downloadable from the task outputs."""
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> outputCompiledSql = Property.ofValue(false);

    @Schema(
        title = "Alert webhook",
        description = """
            When set, POSTs a JSON alert to `url` for each distinct WARN/ERROR dbt log line as it happens, \
            in addition to the task's own logs and final state. Requires `logFormat: JSON` (the default); \
            with any other log format no alerts are sent. Alerting is best-effort: a slow, unreachable, or \
            failing webhook never fails or delays the task."""
    )
    @PluginProperty(group = "advanced")
    @ToString.Exclude
    private AlertWebhook alertWebhook;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var logger = runContext.logger();

        KVStore storeManifestKvStore = null;
        KVStore storeSourcesKvStore = null;
        AtomicBoolean hasWarning = new AtomicBoolean(false);
        // dbt overwrites run_results.json on each command, so the logs keep the status of nodes an earlier command ran.
        var loggedStatuses = new ConcurrentHashMap<String, String>();
        WebhookAlerter alerter = this.buildAlerter(runContext);

        try {
            // Fail early, before the dbt run, when a store namespace is empty
            if (this.getStoreManifest() != null) {
                storeManifestKvStore = namespaceKv(runContext, this.getStoreManifest(), "storeManifest");
            }
            if (this.getStoreSources() != null) {
                storeSourcesKvStore = namespaceKv(runContext, this.getStoreSources(), "storeSources");
            }

            var rEngine = runContext.render(this.engine).as(Engine.class).orElse(Engine.CORE);
            var rOutputCompiledSql = runContext.render(this.outputCompiledSql).as(Boolean.class).orElse(false);

            CommandsWrapper builtCommandsWrapper = this.commands(runContext)
                .withEnableOutputDirectory(true) // force the output dir, so we can get the run_results.json and manifest.json files on each task runners
                .withLogConsumer(new DbtLogConsumer(runContext, hasWarning, alerter, loggedStatuses));

            final CommandsWrapper commandsWrapper = builtCommandsWrapper.getContainerImage() == null
                ? builtCommandsWrapper.withContainerImage(rEngine == Engine.FUSION ? FUSION_IMAGE : CORE_IMAGE)
                : builtCommandsWrapper;

            var rProjectDir = runContext.render(projectDir).as(String.class);
            var projectWorkingDirectory = rProjectDir.isPresent()
                ? resolveProjectDir(commandsWrapper.getWorkingDirectory(), rProjectDir.get())
                : commandsWrapper.getWorkingDirectory();

            logger.info("dbt project working directory: {}", projectWorkingDirectory);

            // Load manifest from KV store
            if (this.getLoadManifest() != null) {
                loadArtifact(
                    runContext, this.getLoadManifest(), "loadManifest", "manifest.json",
                    projectWorkingDirectory.resolve("%s/manifest.json".formatted(TARGET_DIR)),
                    projectWorkingDirectory.resolve("%s/manifest.json".formatted(STATE_DIR))
                );
            }

            if (this.getLoadSources() != null) {
                loadArtifact(
                    runContext, this.getLoadSources(), "loadSources", "sources.json",
                    projectWorkingDirectory.resolve("%s/sources.json".formatted(STATE_DIR))
                );
            }

            String profilesString = runContext.render(profiles).as(String.class).orElse(null);
            if (profilesString != null && !profilesString.isEmpty()) {
                var profileFile = new File(commandsWrapper.getWorkingDirectory().toString(), "profiles.yml");
                if (profileFile.exists()) {
                    logger.info("A 'profiles.yml' file already exists in the task working directory; it will be overridden.");
                }
                FileUtils.writeStringToFile(profileFile, profilesString, StandardCharsets.UTF_8);
            }

            var rOriginalCommands = runContext.render(this.commands).asList(String.class);
            var retryCommand = runContext.render(this.durable).as(Boolean.class).orElse(false)
                ? DbtRetry.commandFor(rOriginalCommands)
                : Optional.<String> empty();
            var runResultsPath = projectWorkingDirectory.resolve("%s/run_results.json".formatted(TARGET_DIR));
            var isResuming = retryCommand.isPresent() && restoreRunResults(runContext, runResultsPath);
            var rCommands = isResuming ? List.of(retryCommand.get()) : rOriginalCommands;
            if (isResuming) {
                logger.info("Resuming the previous failed attempt: `dbt retry` only runs its failed and skipped nodes.");
            }
            var runResultsTimeBeforeRun = lastModifiedTime(runResultsPath);

            if (rEngine == Engine.FUSION && rCommands.stream().anyMatch(command -> command.contains("--partial-parse") || command.contains("--no-partial-parse"))) {
                logger.warn("The '--partial-parse' and '--no-partial-parse' flags are not supported by the FUSION engine and will be silently ignored by dbt.");
            }

            LogFormat rLogFormat = runContext.render(this.logFormat).as(LogFormat.class).orElseThrow();

            if (this.alertWebhook != null && !LogFormat.JSON.equals(rLogFormat)) {
                logger.warn("alertWebhook requires logFormat JSON; no alerts will be sent");
            }

            final String logPathArg = " --log-path logs";

            ScriptOutput runResults;
            try {
                runResults = commandsWrapper
                    .addEnv(
                        Map.of(
                            "PYTHONUNBUFFERED", "true",
                            "PIP_ROOT_USER_ACTION", "ignore"
                        )
                    )
                    .withInterpreter(this.interpreter)
                    .withBeforeCommands(this.beforeCommands)
                    .withBeforeCommandsWithOptions(true)
                    .withCommands(
                        Property.ofValue(
                            rCommands.stream()
                                .map(command ->
                                {
                                    if (!command.startsWith("dbt")) {
                                        return command;
                                    }

                                    if (rProjectDir.orElse(null) != null && !command.contains("--project-dir")) {
                                        command = command.concat(" --project-dir " + ShellQuote.quote(rProjectDir.get()));
                                    }

                                    if (!LogFormat.NONE.equals(rLogFormat) && !command.contains("--log-format")) {
                                        command = command.concat(" --log-format " + rLogFormat.toString().toLowerCase());
                                    }

                                    if (!command.contains("--log-path")) {
                                        command = command.concat(logPathArg);
                                    }

                                    return command;
                                })
                                .toList()
                        )
                    )
                    .run();
            } catch (Exception e) {
                runResults = (e instanceof RunnableTaskException rte && rte.getOutput() instanceof ScriptOutput so)
                    ? so
                    : ScriptOutput.builder().exitCode(1).outputFiles(new HashMap<>()).build();

                // Exit code 1 means that dbt ended by itself: when it is killed, its results can miss the nodes it never reached.
                if (retryCommand.isPresent() && e instanceof RunnableTaskException failure && failure.getOutput() == runResults && Objects.equals(runResults.getExitCode(), 1)) {
                    saveRunResults(runContext, runResultsPath, runResultsTimeBeforeRun, runResults);
                }

                if (this.getStoreManifest() != null) {
                    logger.info("Run failed: `manifest.json` not stored, so the previous baseline in the KV Store is kept and the failed models are retried next time.");
                }
                if (this.getStoreSources() != null) {
                    logger.info("Run failed: `sources.json` not stored, so the previous baseline in the KV Store is kept.");
                }

                var failedGraph = parseRunResults(runContext, projectWorkingDirectory, runResults, null, loggedStatuses); // no KV store: a failed run never becomes the manifest baseline
                throw new RunnableTaskException(e.getMessage(), output(runResults, failedGraph, hasWarning.get(), rOutputCompiledSql));
            }

            var graph = parseRunResults(runContext, projectWorkingDirectory, runResults, storeManifestKvStore, loggedStatuses);
            storeSourcesIfPresent(runContext, storeSourcesKvStore, projectWorkingDirectory, runResults);
            return output(runResults, graph, hasWarning.get(), rOutputCompiledSql);
        } finally {
            if (alerter != null) {
                alerter.close();
            }
        }
    }

    // Never fails the task: without the results, the whole command runs again.
    private static boolean restoreRunResults(RunContext runContext, Path runResultsPath) {
        try {
            var checkpoints = runContext.checkpoints();
            var saved = checkpoints == null ? Optional.<String> empty() : checkpoints.get(RUN_RESULTS_CHECKPOINT_KEY);
            if (saved.isEmpty()) {
                return false;
            }
            if (!DbtArtifacts.isInsideWorkingDir(runContext.workingDir().path(), runResultsPath)) {
                runContext.logger().warn("Could not resume the previous failed attempt, the whole command runs again: '{}' resolves outside the task working directory.", runResultsPath);
                return false;
            }
            try (var is = runContext.storage().getFile(URI.create(saved.get()))) {
                Files.createDirectories(runResultsPath.getParent());
                Files.copy(is, runResultsPath, StandardCopyOption.REPLACE_EXISTING);
            }
            return true;
        } catch (Exception e) {
            runContext.logger().warn("Could not resume the previous failed attempt, the whole command runs again: {}", e.getMessage());
            return false;
        }
    }

    // Never fails the task: without the checkpoint, the next attempt runs the whole command again.
    private static void saveRunResults(RunContext runContext, Path runResultsPath, FileTime timeBeforeRun, ScriptOutput run) {
        try {
            var checkpoints = runContext.checkpoints();
            if (checkpoints == null || !DbtArtifacts.isInsideWorkingDir(runContext.workingDir().path(), runResultsPath)) {
                return;
            }

            DbtArtifacts.restoreIfCaptured(runContext, runResultsPath.toFile(), run.getOutputFiles());
            // An unchanged file comes from an earlier run, not from the command that just failed.
            if (Objects.equals(lastModifiedTime(runResultsPath), timeBeforeRun) || !DbtRetry.isResumable(ResultParser.readRunResultQuietly(runResultsPath.toFile()))) {
                return;
            }

            try (var is = Files.newInputStream(runResultsPath)) {
                checkpoints.set(RUN_RESULTS_CHECKPOINT_KEY, runContext.storage().putFile(is, "dbt_retry_run_results.json").toString());
            }
            runContext.logger().info("Saved `run_results.json`, the next attempt only runs the failed and skipped nodes.");
        } catch (Exception e) {
            runContext.logger().warn("Could not save `run_results.json`, the next attempt runs the whole command again: {}", e.getMessage());
        }
    }

    private static FileTime lastModifiedTime(Path file) throws IOException {
        return Files.exists(file) ? Files.getLastModifiedTime(file) : null;
    }

    private WebhookAlerter buildAlerter(RunContext runContext) throws IllegalVariableEvaluationException {
        if (this.alertWebhook == null) {
            return null;
        }

        var rUrl = runContext.render(this.alertWebhook.getUrl()).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`alertWebhook.url` must be set when `alertWebhook` is configured."));
        var rLevel = runContext.render(this.alertWebhook.getLevel()).as(AlertLevel.class).orElse(AlertLevel.WARN);

        return new WebhookAlerter(runContext, rUrl, rLevel);
    }

    private ModelGraph.Stored parseRunResults(RunContext runContext, Path projectWorkingDirectory, ScriptOutput run, KVStore storeManifestKvStore, Map<String, String> loggedStatuses)
        throws IllegalVariableEvaluationException, IOException {
        File manifestFile = projectWorkingDirectory.resolve("target/manifest.json").toFile();
        File runResultsFile = projectWorkingDirectory.resolve("target/run_results.json").toFile();
        DbtArtifacts.restoreIfCaptured(runContext, manifestFile, run.getOutputFiles());
        DbtArtifacts.restoreIfCaptured(runContext, runResultsFile, run.getOutputFiles());
        var rParseRunResults = runContext.render(this.parseRunResults).as(Boolean.class).orElse(Boolean.TRUE);
        Manifest manifest = null;
        RunResult preParsedRunResults = null;
        if (!manifestFile.exists()) {
            runContext.logger().warn("dbt manifest not found at {} (assets will NOT be emitted)", manifestFile.getAbsolutePath());
        } else {
            runContext.logger().info("dbt manifest found at {}", manifestFile.getAbsolutePath());
            if (storeManifestKvStore != null) {
                storeArtifact(runContext, storeManifestKvStore, this.getStoreManifest(), "storeManifest", manifestFile);
            }

            // run_results is read here (at most once) ahead of the asset emit so test outcomes land on
            // each model's asset metadata, and the parsed result rides back for parseRunResult below
            // instead of being read from disk a second time.
            ResultParser.ManifestResult manifestResult = ResultParser.parseManifestWithAssets(
                runContext, manifestFile, runResultsFile, rParseRunResults
            );
            runContext.logger().info(
                "Manifest parse done. uri={}, metadata={}, nodes={}",
                manifestResult.uri(),
                manifestResult.manifest() != null ? manifestResult.manifest().getMetadata().size() : -1,
                manifestResult.manifest() != null ? manifestResult.manifest().getNodes().size() : -1
            );
            manifest = manifestResult.manifest();
            preParsedRunResults = manifestResult.runResult();
            run.getOutputFiles().put("manifest.json", manifestResult.uri());
        }

        if (rParseRunResults && runResultsFile.exists()) {
            URI results = ResultParser.parseRunResult(runContext, runResultsFile, manifest, true, preParsedRunResults);
            run.getOutputFiles().put("run_results.json", results);
        }

        // The graph needs run statuses even when `parseRunResults` is off, otherwise every node would read `not-run`.
        var graphRunResults = preParsedRunResults != null ? preParsedRunResults : ResultParser.readRunResultQuietly(runResultsFile);
        return ModelGraph.store(runContext, manifest, withLoggedStatuses(graphRunResults, loggedStatuses));
    }

    private static Output output(ScriptOutput run, ModelGraph.Stored graph, boolean warningDetected, boolean compiledSqlEnabled) {
        return Output.builder()
            .warningDetected(warningDetected)
            .outputFiles(run.getOutputFiles())
            .exitCode(run.getExitCode())
            .vars(run.getVars())
            .graph(graph == null ? null : graph.uri())
            .graphSummary(graph == null ? null : graph.summary())
            .compiledSqlEnabled(compiledSqlEnabled)
            .build();
    }

    // Nodes missing from the last command's run_results.json take the last result status dbt logged for them.
    static RunResult withLoggedStatuses(RunResult runResult, Map<String, String> loggedStatuses) {
        var fromLogs = RunResult.builder()
            .results(loggedStatuses.entrySet().stream().<RunResult.Result> map(logged -> RunResult.Result.builder().uniqueId(logged.getKey()).status(logged.getValue()).build()).toList())
            .build();
        return ModelGraph.merge(fromLogs, runResult);
    }

    private static Path resolveProjectDir(Path workingDirectory, String dir) throws IOException {
        var normalizedWorkingDirectory = workingDirectory.normalize();
        var message = "`projectDir` must be a relative path inside the task working directory, without symbolic links leaving it, got '%s'.".formatted(dir);
        var resolved = normalizedWorkingDirectory.resolve(dir).normalize();
        if (Path.of(dir).isAbsolute() || !resolved.startsWith(normalizedWorkingDirectory)) {
            throw new IllegalArgumentException(message);
        }
        if (!DbtArtifacts.isInsideWorkingDir(normalizedWorkingDirectory, resolved)) {
            throw new IllegalArgumentException(message);
        }
        return resolved;
    }

    private static KVStore namespaceKv(RunContext runContext, KvStoreManifest source, String propertyName) throws IllegalVariableEvaluationException {
        return runContext.namespaceKv(
            runContext.render(source.getNamespace()).as(String.class)
                .orElseThrow(() -> new IllegalArgumentException("`%s.namespace` must not be empty.".formatted(propertyName)))
        );
    }

    private static String renderKey(RunContext runContext, KvStoreManifest source, String propertyName) throws IllegalVariableEvaluationException {
        return runContext.render(source.getKey()).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("`%s.key` must not be empty.".formatted(propertyName)));
    }

    private void loadArtifact(RunContext runContext, KvStoreManifest source, String propertyName, String artifactName, Path... targetFiles)
        throws IOException, ResourceExpiredException, IllegalVariableEvaluationException {
        var kvStore = namespaceKv(runContext, source, propertyName);
        var rKey = renderKey(runContext, source, propertyName);
        var value = kvStore.getValue(rKey).map(KVValue::value).orElse(null);

        if (value == null || (value instanceof String text && text.isBlank()) || (value instanceof Map<?, ?> map && map.isEmpty())) {
            runContext.logger().warn(
                "Property `{}` has been used but no {} has been found in the KV Store under key '{}'. dbt state selectors that need it will fail on this run.",
                propertyName, artifactName, rKey
            );
            return;
        }
        // The shared mapper drops null values, which dbt reads as a changed node (`freshness.error_after.count: null`), so every source would count as `state:modified`.
        var content = value instanceof String valueAsString
            ? valueAsString
            : JacksonMapper.ofJsonWithNullValues().writeValueAsString(value);

        var workingDirectory = runContext.workingDir().path();
        for (var targetFile : targetFiles) {
            if (!DbtArtifacts.isInsideWorkingDir(workingDirectory, targetFile)) {
                throw new IllegalArgumentException(
                    "Refusing to write the `%s` artifact to '%s': it resolves outside the task working directory through a symbolic link.".formatted(propertyName, targetFile)
                );
            }
            FileUtils.writeStringToFile(targetFile.toFile(), content, StandardCharsets.UTF_8);
        }
    }

    private void storeArtifact(RunContext runContext, KVStore kvStore, KvStoreManifest target, String propertyName, File artifact)
        throws IllegalVariableEvaluationException, IOException {
        var artifactPath = artifact.toPath();
        if (Files.isSymbolicLink(artifactPath) || !DbtArtifacts.isInsideWorkingDir(runContext.workingDir().path(), artifactPath)) {
            runContext.logger().warn(
                "`{}` skipped: '{}' is a symbolic link or resolves outside the task working directory, it is never copied to the KV Store.",
                propertyName, artifactPath
            );
            return;
        }

        var rKey = renderKey(runContext, target, propertyName);
        kvStore.put(rKey, new KVValueAndMetadata(null, JacksonMapper.toObject(Files.readString(artifactPath))));
    }

    private void storeSourcesIfPresent(RunContext runContext, KVStore storeSourcesKvStore, Path projectWorkingDirectory, ScriptOutput run)
        throws IllegalVariableEvaluationException, IOException {
        if (storeSourcesKvStore == null) {
            return;
        }

        var sourcesFile = projectWorkingDirectory.resolve("%s/sources.json".formatted(TARGET_DIR)).toFile();
        DbtArtifacts.restoreIfCaptured(runContext, sourcesFile, run.getOutputFiles());
        if (!Files.exists(sourcesFile.toPath(), LinkOption.NOFOLLOW_LINKS)) {
            runContext.logger().info("No `target/sources.json` found (is `dbt source freshness` part of `commands`?), nothing stored for `storeSources`.");
            return;
        }

        storeArtifact(runContext, storeSourcesKvStore, this.getStoreSources(), "storeSources", sourcesFile);
    }

    @SuperBuilder
    @Getter
    public static class Output extends ScriptOutput {
        @Builder.Default
        private final transient boolean warningDetected = false;

        @Schema(
            title = "Model dependency graph",
            description = """
                Internal storage URI of `graph.json`: models, seeds, snapshots and sources with their run status and execution time, and the edges between them. Absent when the manifest could not be read."""
        )
        private final URI graph;

        @Schema(title = "Counts of the model dependency graph")
        private final ModelGraph.Summary graphSummary;

        @Schema(title = "Whether the compiled SQL of this run's models can be shown, from `outputCompiledSql`")
        private final Boolean compiledSqlEnabled;

        @Override
        public Optional<State.Type> finalState() {
            return this.warningDetected ? Optional.of(State.Type.WARNING) : Optional.empty();
        }
    }

    @Builder
    @Getter
    public static class KvStoreManifest {
        @NotNull
        @Schema(title = "Key", description = "KV store key holding the dbt artifact (`manifest.json` or `sources.json`)")
        Property<String> key;

        @NotNull
        @Schema(title = "Namespace", description = "KV store namespace holding the dbt artifact (`manifest.json` or `sources.json`)")
        Property<String> namespace;
    }

    enum LogFormat {
        JSON,
        TEXT,
        DEBUG,
        NONE
    }

    public enum Engine {
        CORE,
        FUSION
    }

    @Builder
    @Jacksonized
    @Getter
    public static class AlertWebhook {
        @NotNull
        @PluginProperty(secret = true)
        @ToString.Exclude
        @Schema(
            title = "Webhook URL",
            description = "The URL alerts are POSTed to, e.g. a Slack incoming webhook. Use `{{ secret('...') }}` rather than a literal URL, since it is effectively a bearer credential."
        )
        Property<String> url;

        @Builder.Default
        @Schema(
            title = "Minimum alert level",
            description = "Minimum dbt log level that triggers an alert. `WARN` (default) alerts on both warnings and errors; `ERROR` alerts on errors only."
        )
        Property<AlertLevel> level = Property.ofValue(AlertLevel.WARN);
    }

    enum AlertLevel {
        WARN,
        ERROR
    }
}
