package io.kestra.plugin.dbt.cli;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.runner.Process;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;

@KestraTest
class SetupTest {
    private static final String PAYLOAD = "{{ 1 + 1 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldKeepPebbleExpressionWhenRenderedInputContainsOne() throws Exception {
        var setup = Setup.builder()
            .id(IdUtils.create())
            .type(Setup.class.getName())
            .taskRunner(Process.instance())
            .pythonPath("true")
            // fake pip that logs its arguments, so no network or python is needed
            .beforeCommands(
                Property.ofValue(
                    List.of(
                        "mkdir -p bin && printf '#!/bin/sh\\n[ \"$2\" = -r ] && cat \"$3\" >> pip.log; exit 0\\n' > bin/pip && chmod +x bin/pip"
                    )
                )
            )
            .requirements(Property.ofExpression("[\"{{ inputs.payload }}\"]"))
            .profiles(Property.ofValue(Map.of("target", PAYLOAD)))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, setup, Map.of("payload", PAYLOAD));

        setup.run(runContext);

        var pipLog = Files.readString(runContext.workingDir().resolve(Path.of("pip.log")), StandardCharsets.UTF_8);
        var profiles = Files.readString(runContext.workingDir().resolve(Path.of(".profile/profiles.yml")), StandardCharsets.UTF_8);

        assertThat(pipLog, containsString(PAYLOAD));
        assertThat(profiles, containsString(PAYLOAD));
    }

    static Stream<Arguments> inputFilesForms() {
        return Stream.of(
            Arguments.of("inline map", "{a.sql: '{{ inputs.data }}'}"),
            Arguments.of("JSON string", "'{\"a.sql\": \"{{ inputs.data }}\"}'"),
            Arguments.of("JSON string built with a filter", "'{\"a.sql\": {{ inputs.data | toJson }}}'"),
            Arguments.of("map as one expression", "\"{{ {'a.sql': inputs.data} }}\""),
            Arguments.of("JSON map from a variable", "\"{{ inputs.files }}\"")
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("inputFilesForms")
    void shouldRenderInputFilesOnce(String form, String inputFiles) throws Exception {
        var data = "{{ 7 * 7 }} {{ ref('orders') }}";

        var runContext = runSetup(inputFiles, Map.of("data", data, "files", "{\"a.sql\": \"" + data + "\"}"));

        assertThat(read(runContext, "a.sql"), is(data));
    }

    @Test
    void shouldKeepQuotesAndLineBreaksOfDataInInlineMap() throws Exception {
        var data = "select \"id\"\nfrom {{ ref('orders') }} -- C:\\new";

        var runContext = runSetup("{a.sql: '{{ inputs.data }}'}", Map.of("data", data));

        assertThat(read(runContext, "a.sql"), is(data));
    }

    static Stream<Arguments> rawForms() {
        return Stream.of(
            Arguments.of("inline map", "{a.sql: \"{% raw %}{{ config(materialized='view') }}{% endraw %}\"}"),
            Arguments.of("JSON string", "'{\"a.sql\": \"{% raw %}{{ config(materialized=''view'') }}{% endraw %}\"}'")
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawForms")
    void shouldKeepJinjaEscapedInTheFlow(String form, String inputFiles) throws Exception {
        var runContext = runSetup(inputFiles, Map.of());

        assertThat(read(runContext, "a.sql"), is("{{ config(materialized='view') }}"));
    }

    @Test
    void shouldResolveWorkingDir() throws Exception {
        var runContext = runSetup("{a.sql: '{{ workingDir }}'}", Map.of());

        assertThat(read(runContext, "a.sql"), is(runContext.workingDir().path().toString()));
    }

    @Test
    void shouldFetchInternalStorageUriWithoutRenderingIt() throws Exception {
        var data = "{{ ref('orders') }} {% raw %}kept{% endraw %}";
        var uri = runContextFactory.of().storage()
            .putFile(new ByteArrayInputStream(data.getBytes(StandardCharsets.UTF_8)), "model.sql");

        var runContext = runSetup("{models/a.sql: '{{ inputs.uri }}'}", Map.of("uri", uri.toString()));

        assertThat(read(runContext, "models/a.sql"), is(data));
    }

    @Test
    void shouldSkipEntriesWithoutContent() throws Exception {
        var runContext = runSetup("\"{{ {'a.sql': null, 'b.sql': 'b'} }}\"", Map.of());

        assertThat(Files.exists(runContext.workingDir().path().resolve("a.sql")), is(false));
        assertThat(read(runContext, "b.sql"), is("b"));
    }

    private RunContext runSetup(String inputFiles, Map<String, Object> inputs) throws Exception {
        var setup = JacksonMapper.ofYaml().readValue(
            """
                id: %s
                type: %s
                pythonPath: "true"
                beforeCommands:
                  - mkdir -p bin && printf 'exit 0' > bin/pip && chmod +x bin/pip
                requirements: [dbt-duckdb]
                profiles: {target: dev}
                taskRunner:
                  type: io.kestra.plugin.core.runner.Process
                inputFiles: %s
                """.formatted("setup" + IdUtils.create(), Setup.class.getName(), inputFiles),
            Setup.class
        );
        var runContext = TestsUtils.mockRunContext(runContextFactory, setup, inputs);

        setup.run(runContext);

        return runContext;
    }

    private static String read(RunContext runContext, String file) throws IOException {
        return Files.readString(runContext.workingDir().path().resolve(file), StandardCharsets.UTF_8);
    }
}

