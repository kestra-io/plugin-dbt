package io.kestra.plugin.dbt.cli;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.List;

import org.apache.commons.io.FileUtils;

import com.fasterxml.jackson.annotation.JsonSetter;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.*;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.dbt.ResultParser;
import io.kestra.plugin.scripts.exec.scripts.models.DockerOptions;
import io.kestra.plugin.scripts.exec.scripts.models.RunnerType;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;
import io.kestra.plugin.scripts.exec.scripts.runners.CommandsWrapper;
import io.kestra.plugin.scripts.runner.docker.Docker;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractDbt extends Task implements RunnableTask<ScriptOutput>, NamespaceFilesInterface, InputFilesInterface, OutputFilesInterface {
    private static final String DEFAULT_IMAGE = "ghcr.io/kestra-io/dbt";

    @Builder.Default
    @Schema(
        title = "Stop execution at the first failure"
    )
    Property<Boolean> failFast = Property.ofValue(false);

    @Builder.Default
    @Schema(
        title = "When dbt would normally warn, raise an exception",
        description = "Examples include --models that selects nothing, deprecations, configurations with no " +
            "associated models, invalid test configurations, and missing sources/refs in tests."
    )
    Property<Boolean> warnError = Property.ofValue(false);

    @Builder.Default
    @Schema(
        title = "Display debug logging during dbt execution",
        description = "Useful for debugging and making bug reports."
    )
    Property<Boolean> debug = Property.ofValue(false);

    @Schema(
        title = "Which directory to look in for the dbt_project.yml file",
        description = """
            Default is the current working directory and its parents. \
            The value is passed literally: shell syntax such as `~` or `$HOME` is not evaluated."""
    )
    Property<String> projectDir;

    @Builder.Default
    @Schema(
        title = "The path to the dbt CLI",
        description = """
            The value is passed literally, split on whitespace (e.g. `uv run dbt`). \
            Shell syntax such as `~`, `$HOME` or `ENV=x dbt` is not evaluated. \
            It must not be blank."""
    )
    Property<String> dbtPath = Property.ofValue("./bin/dbt");

    @Schema(
        title = "The `profiles.yml` file content",
        description = "If a `profiles.yml` file already exists in the current working directory, it will be overridden."
    )
    Property<String> profiles;

    @Schema(
        title = "The task runner to use",
        description = """
            Task runners are provided by plugins, each have their own properties.
            If you change from the default one, be careful to also configure the entrypoint to an empty list if needed."""
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    @Valid
    protected TaskRunner<?> taskRunner = Docker.builder()
        .type(Docker.class.getName())
        .entryPoint(new ArrayList<>())
        .build();

    @Schema(title = "The task runner container image, only used if the task runner is container-based")
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<String> containerImage = Property.ofValue(DEFAULT_IMAGE);

    @Schema(
        title = "The runner type",
        description = "Deprecated, use 'taskRunner' instead."
    )
    @Deprecated
    @PluginProperty(group = "execution")
    protected Property<RunnerType> runner;

    @Schema(
        title = "Deprecated, use 'taskRunner' instead"
    )
    @Deprecated
    @PluginProperty(group = "execution")
    private Property<DockerOptions> docker;

    @Schema(title = "Deprecated, use the `docker` property instead", deprecated = true)
    @Deprecated
    @PluginProperty(group = "advanced")
    private Property<DockerOptions> dockerOptions;

    @JsonSetter
    public void setDockerOptions(Property<DockerOptions> dockerOptions) {
        this.dockerOptions = dockerOptions;
        this.docker = dockerOptions;
    }

    @Schema(
        title = "Additional environment variables for the current process"
    )
    @PluginProperty(group = "execution")
    protected Property<Map<String, String>> env;

    @Builder.Default
    @Schema(
        title = "Parse run result",
        description = """
            Parsing run result to display duration of each task inside dbt.
            The parsed artifacts are added to `outputFiles` as `manifest.json` and `run_results.json`, next to any copy an `outputFiles` pattern captured under its own path (for example `dbt/target/manifest.json`)."""
    )
    @PluginProperty(group = "advanced")
    protected Property<Boolean> parseRunResults = Property.ofValue(Boolean.TRUE);

    private NamespaceFiles namespaceFiles;

    private Object inputFiles;

    private Property<List<String>> outputFiles;

    protected abstract java.util.List<String> dbtCommands(RunContext runContext) throws IllegalVariableEvaluationException;

    @Override
    public ScriptOutput run(RunContext runContext) throws Exception {
        var renderedOutputFiles = runContext.render(this.outputFiles).asList(String.class);
        var renderedEnvMap = runContext.render(this.getEnv()).asMap(String.class, String.class);

        CommandsWrapper commandsWrapper = new CommandsWrapper(runContext)
            .withEnv(renderedEnvMap.isEmpty() ? new HashMap<>() : renderedEnvMap)
            .withNamespaceFiles(namespaceFiles)
            .withInputFiles(inputFiles)
            .withOutputFiles(renderedOutputFiles.isEmpty() ? null : renderedOutputFiles)
            .withRunnerType(runContext.render(this.getRunner()).as(RunnerType.class).orElse(null))
            .withDockerOptions(runContext.render(this.getDocker()).as(DockerOptions.class).orElse(null))
            .withContainerImage(runContext.render(this.getContainerImage()).as(String.class).orElseThrow())
            .withTaskRunner(this.taskRunner)
            .withLogConsumer(new DbtLogConsumer(runContext))
            .withEnableOutputDirectory(true); //force output files on task runners
        Path workingDirectory = commandsWrapper.getWorkingDirectory();

        Optional<String> profileString = runContext.render(profiles).as(String.class);
        if (profileString.isPresent() && !profileString.get().isEmpty()) {
            if (Files.exists(Path.of(".profiles/profiles.yml"))) {
                runContext.logger().warn("A 'profiles.yml' file already exist in the task working directory, it will be overridden.");
            }

            FileUtils.writeStringToFile(
                new File(workingDirectory.resolve(".profile").toString(), "profiles.yml"),
                profileString.get(),
                StandardCharsets.UTF_8
            );
        }

        ScriptOutput run = commandsWrapper
            .addEnv(
                Map.of(
                    "PYTHONUNBUFFERED", "true",
                    "PIP_ROOT_USER_ACTION", "ignore"
                )
            )
            .withInterpreter(Property.ofValue(List.of("/bin/sh", "-c")))
            .withCommands(
                Property.ofValue(List.of(createDbtCommand(runContext)))
            )
            .run();

        parseResults(runContext, workingDirectory, run);

        return run;
    }

    private String createDbtCommand(RunContext runContext) throws IllegalVariableEvaluationException {
        var rDbtPath = runContext.render(this.dbtPath).as(String.class).orElse("./bin/dbt");
        if (rDbtPath.isBlank()) {
            throw new IllegalArgumentException("`dbtPath` must not be blank");
        }

        List<String> commands = new ArrayList<>(
            List.of(
                ShellQuote.quoteWords(rDbtPath),
                "--log-format json"
            )
        );

        if (runContext.render(this.debug).as(Boolean.class).orElse(false)) {
            commands.add("--debug");
        }

        if (runContext.render(this.failFast).as(Boolean.class).orElse(false)) {
            commands.add("--fail-fast");
        }

        if (runContext.render(this.warnError).as(Boolean.class).orElse(false)) {
            commands.add("--warn-error");
        }

        commands.addAll(dbtCommands(runContext));

        if (runContext.render(this.projectDir).as(String.class).isPresent()) {
            commands.add("--project-dir \"$WORKING_DIR\"/" + ShellQuote.quote(runContext.render(this.projectDir).as(String.class).get()));
        } else {
            commands.add("--project-dir \"$WORKING_DIR\"");
        }

        return String.join(" ", commands);
    }

    protected void parseResults(RunContext runContext, Path workingDirectory, ScriptOutput scriptOutput) throws IllegalVariableEvaluationException, IOException {
        String baseDir = runContext.render(this.projectDir).as(String.class).orElse("");

        File manifestFile = workingDirectory.resolve(baseDir + "target/manifest.json").toFile();
        File runResults = workingDirectory.resolve(baseDir + "target/run_results.json").toFile();
        DbtArtifacts.restoreIfCaptured(runContext, manifestFile, scriptOutput.getOutputFiles());
        DbtArtifacts.restoreIfCaptured(runContext, runResults, scriptOutput.getOutputFiles());
        var rParseRunResults = runContext.render(this.parseRunResults).as(Boolean.class).orElse(true);
        io.kestra.plugin.dbt.models.Manifest manifest = null;
        io.kestra.plugin.dbt.models.RunResult preParsedRunResults = null;

        if (manifestFile.exists()) {
            // run_results is read here (at most once) ahead of the asset emit so test outcomes land on
            // each model's asset metadata, and the parsed result rides back for parseRunResult below
            // instead of being read from disk a second time.
            ResultParser.ManifestResult manifestResult = ResultParser.parseManifestWithAssets(
                runContext, manifestFile, runResults, rParseRunResults
            );
            manifest = manifestResult.manifest();
            preParsedRunResults = manifestResult.runResult();
            scriptOutput.getOutputFiles().put("manifest.json", manifestResult.uri());
        }

        if (rParseRunResults && runResults.exists()) {
            URI results = ResultParser.parseRunResult(runContext, runResults, manifest, true, preParsedRunResults);
            scriptOutput.getOutputFiles().put("run_results.json", results);
        }
    }
}
