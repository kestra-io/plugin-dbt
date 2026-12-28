package io.kestra.plugin.dbt.cli;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.List;

import org.apache.commons.io.FileUtils;

import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.runners.PluginUtilsService;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.NamespaceFilesUtils;
import io.kestra.plugin.scripts.exec.AbstractExecScript;
import io.kestra.plugin.scripts.exec.scripts.models.DockerOptions;
import io.kestra.plugin.scripts.exec.scripts.models.ScriptOutput;
import io.kestra.plugin.scripts.exec.scripts.runners.CommandsWrapper;
import io.kestra.plugin.scripts.runner.docker.Docker;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Setup dbt in a Python virtualenv (Deprecated)",
    description = "This task is deprecated, please use the [io.kestra.plugin.dbt.cli.DbtCLI](https://kestra.io/plugins/tasks/io.kestra.plugin.dbt.cli.DbtCLI) task instead.",
    deprecated = true
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Setup dbt by installing pip dependencies in a Python virtualenv and initializing the profile directory.",
            code = """
                id: dbt_setup
                namespace: company.team

                tasks:
                  - id: working_directory
                    type: io.kestra.plugin.core.flow.WorkingDirectory
                    tasks:
                      - id: clone_repository
                        type: io.kestra.plugin.git.Clone
                        url: https://github.com/kestra-io/dbt-demo
                        branch: main

                      - id: dbt_setup
                        type: io.kestra.plugin.dbt.cli.Setup
                        requirements:
                          - dbt-duckdb
                        profiles:
                          jaffle_shop:
                            outputs:
                              dev:
                                type: duckdb
                                path: ':memory:'
                                extensions:
                                  - parquet
                            target: dev

                      - id: dbt_build
                        type: io.kestra.plugin.dbt.cli.Build
                """
        )
    }
)
@Deprecated
public class Setup extends AbstractExecScript implements RunnableTask<ScriptOutput> {
    static final private ObjectMapper MAPPER = JacksonMapper.ofYaml();

    private static final String REQUIREMENTS_FILE = ".kestra-requirements.txt";
    private static final String DEFAULT_IMAGE = "python";
    private static final TypeReference<Map<String, String>> FILES_TYPE = new TypeReference<>() {
    };

    @Schema(
        title = "The `profiles.yml` file content. Can be an object (a map) or a string",
        anyOf = { Map.class, String.class }
    )
    @NotNull
    Property<Object> profiles;

    @Builder.Default
    @Schema(
        title = "The python interpreter to use",
        description = """
            Set the python interpreter path to use. \
            The value is passed literally, split on whitespace: shell syntax such as `~`, `$HOME` or `ENV=x python` is not evaluated. \
            It must not be blank."""
    )
    @NotNull
    @NotEmpty
    @PluginProperty(dynamic = true, group = "execution")
    private final String pythonPath = DEFAULT_IMAGE;

    @Schema(
        title = "List of python dependencies to add to the python execution process",
        description = """
            Python dependencies list to setup in the virtualenv. It must at least provides dbt. \
            Each item is written as one line of a requirements.txt file: use one package spec per item (for example `dbt-duckdb==1.8.0`). \
            Several packages in one item (`dbt-core dbt-duckdb`) or pip flags added to a package (`--upgrade dbt-duckdb`) are not supported; \
            use one item per package. A standalone option line such as `--extra-index-url https://example.com/simple` is its own item."""
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<List<String>> requirements;

    @Builder.Default
    @Schema(
        title = "Exit if any non true return value",
        description = "This tells bash that it should exit the script if any statement returns a non-true return value. \n" +
            "The benefit of using -e is that it prevents errors snowballing into serious issues when they could " +
            "have been caught earlier. This option is deprecated. Use `failFast` instead."
    )
    @NotNull
    @Deprecated(since = "0.16.0", forRemoval = true)
    @PluginProperty(group = "deprecated")
    protected Property<Boolean> exitOnFailed = Property.ofValue(Boolean.TRUE);

    @Schema(
        title = "Input files are extra files that will be available in the dbt working directory",
        description = "You can define the files as map or a JSON string. " +
            "Each file can be defined inlined or can reference a file from Kestra's internal storage. " +
            "Expressions are rendered once: wrap dbt Jinja written in the flow in `{% raw %}`."
    )
    @PluginProperty(group = "source")
    private Property<Object> inputFiles;

    @Schema(
        title = "The task runner to use",
        description = "Task runners are provided by plugins, each have their own properties."
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    @Valid
    protected TaskRunner<?> taskRunner = Docker.instance();

    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<String> containerImage = Property.ofValue(DEFAULT_IMAGE);

    @Schema(title = "Deprecated, use the `docker` property instead", deprecated = true)
    @Deprecated
    @PluginProperty(group = "deprecated")
    private Property<DockerOptions> dockerOptions;

    @JsonSetter
    public void setDockerOptions(DockerOptions dockerOptions) {
        this.dockerOptions = Property.ofValue(dockerOptions);
    }

    @Override
    protected DockerOptions injectDefaults(RunContext runContext, DockerOptions original) throws IllegalVariableEvaluationException {
        var builder = original.toBuilder();
        if (original.getImage() == null) {
            builder.image(runContext.render(this.getContainerImage()).as(String.class).orElse(DEFAULT_IMAGE));
        }

        return builder.build();
    }

    @Override
    public ScriptOutput run(RunContext runContext) throws Exception {
        // both are written below, so that inputFiles win over namespace files; the getter would also hand the wrapper the Property
        CommandsWrapper commandsWrapper = this.commands(runContext)
            .withInputFiles(null)
            .withNamespaceFiles(null);
        Path workingDirectory = commandsWrapper.getWorkingDirectory();

        var rRequirements = runContext.render(this.requirements).asList(String.class);
        // requirements go through a file so none of their text reaches the shell
        Files.writeString(workingDirectory.resolve(REQUIREMENTS_FILE), String.join("\n", rRequirements) + "\n", StandardCharsets.UTF_8);

        var commands = this.virtualEnvCommand(runContext, workingDirectory);

        // write profile
        File profileDir = workingDirectory.resolve(".profile").toFile();
        // noinspection ResultOfMethodCallIgnored
        profileDir.mkdirs();

        var profilesContent = profilesContent(runContext.render(this.profiles).as(Object.class).orElseThrow(() -> new IllegalArgumentException("`profiles` is required")));
        FileUtils.writeStringToFile(
            new File(profileDir, "profiles.yml"),
            profilesContent,
            StandardCharsets.UTF_8
        );

        var namespaceFiles = this.getNamespaceFiles();
        if (namespaceFiles != null && !Boolean.FALSE.equals(runContext.render(namespaceFiles.getEnabled()).as(Boolean.class).orElse(true))) {
            NamespaceFilesUtils.loadNamespaceFiles(runContext, namespaceFiles);
        }

        PluginUtilsService.createInputFilesRaw(
            runContext,
            workingDirectory,
            this.finalInputFiles(runContext, this.getTaskRunner().additionalVars(runContext, commandsWrapper))
        );

        return commandsWrapper
            .addEnv(
                Map.of(
                    "PYTHONUNBUFFERED", "true",
                    "PIP_ROOT_USER_ACTION", "ignore"
                )
            )
            .withInterpreter(this.interpreter)
            .withBeforeCommands(this.beforeCommands)
            .withBeforeCommandsWithOptions(true)
            .withCommands(Property.ofValue(commands))
            .run();
    }

    private List<String> virtualEnvCommand(RunContext runContext, Path workingDirectory) throws IllegalVariableEvaluationException {
        List<String> renderer = new ArrayList<>();

        var rPythonPath = runContext.render(this.pythonPath);
        if (rPythonPath.isBlank()) {
            throw new IllegalArgumentException("`pythonPath` must not be blank");
        }

        renderer.add(ShellQuote.quoteWords(rPythonPath) + " -m venv --system-site-packages " + ShellQuote.quote(workingDirectory.toString()) + " > /dev/null");

        renderer.addAll(
            Arrays.asList(
                "./bin/pip install pip --upgrade > /dev/null",
                "./bin/pip install -r " + ShellQuote.quote(REQUIREMENTS_FILE) + " > /dev/null"
            )
        );

        return renderer;
    }

    private String profilesContent(Object profiles) throws JsonProcessingException {
        if (profiles instanceof String content) {
            return content;
        }
        if (profiles instanceof Map contentMap) {
            return MAPPER.writeValueAsString(contentMap);
        }
        throw new IllegalArgumentException("The `profiles` attribute must be a String or a Map");
    }

    private Map<String, String> finalInputFiles(RunContext runContext, Map<String, Object> additionalVars) throws IllegalVariableEvaluationException, JsonProcessingException {
        if (this.inputFiles == null) {
            return Map.of();
        }

        // A map is rendered entry by entry, so that quotes or line breaks in a value cannot break its JSON form.
        // Not with asMap, which drops the null entries of a JSON string.
        var expression = this.inputFiles.toString();
        Object rInputFiles = isJsonObject(expression)
            ? runContext.render(JacksonMapper.ofJson().readValue(expression, JacksonMapper.MAP_TYPE_REFERENCE), additionalVars)
            : runContext.render(this.inputFiles).as(Object.class, additionalVars).orElse(Map.of());

        Map<String, String> files = new HashMap<>();
        if (rInputFiles instanceof String json) {
            files.putAll(JacksonMapper.ofJson().readValue(json, FILES_TYPE));
        } else {
            // entry by entry: converting the whole map would drop its null entries
            ((Map<?, ?>) rInputFiles).forEach(
                (name, content) -> files.put((String) name, JacksonMapper.ofJson().convertValue(content, String.class))
            );
        }

        // same as the other script tasks: a null entry of a JSON string gives an empty file
        files.replaceAll((name, content) -> Objects.requireNonNullElse(content, ""));

        return files;
    }

    private static boolean isJsonObject(String expression) {
        try {
            return JacksonMapper.ofJson().readTree(expression).isObject();
        } catch (JsonProcessingException e) {
            return false;
        }
    }
}
