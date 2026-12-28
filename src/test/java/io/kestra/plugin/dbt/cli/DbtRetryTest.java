package io.kestra.plugin.dbt.cli;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.kestra.plugin.dbt.models.RunResult;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class DbtRetryTest {
    @ParameterizedTest
    @CsvSource(
        delimiter = '|', quoteCharacter = '`', value = {
            "dbt build | dbt retry",
            "dbt run --target prod --profiles-dir ./conf | dbt retry --target prod --profiles-dir ./conf",
            "dbt build -t prod --threads=8 | dbt retry -t prod --threads=8",
            "dbt build --vars '{\"day\": \"2026-12-24\"}' -s tag:daily | dbt retry --vars '{\"day\": \"2026-12-24\"}'",
            "dbt build --select model_a model_b+ --exclude 'tag:slow' --target prod | dbt retry --target prod",
            "dbt seed --full-refresh --project-dir dbt --quiet | dbt retry --project-dir dbt --quiet",
            "dbt test --select=model_a --target $DBT_TARGET | dbt retry --target $DBT_TARGET"
        }
    )
    void commandFor_resumableCommand_shouldKeepOnlyOptionsDbtRetryNeeds(String command, String expected) {
        assertThat(DbtRetry.commandFor(List.of(command)), is(Optional.of(expected)));
    }

    @ParameterizedTest
    @ValueSource(
        strings = {
            "dbt",
            "dbt deps",
            "dbt retry",
            "dbt source freshness",
            "dbt --quiet build",
            "echo dbt build",
            "dbt build && dbt test",
            "dbt build | tee logs.txt",
            "dbt build; exit 1",
            "dbt build\ndbt test",
            "dbt build --vars '{a: 1}",
            "dbt build --target",
            "dbt build --defer --state .kestra-state",
            "dbt build --target-path other",
            "dbt build --fail-fast"
        }
    )
    void commandFor_otherCommand_shouldNotBeResumable(String command) {
        assertThat(DbtRetry.commandFor(List.of(command)), is(Optional.empty()));
    }

    @Test
    void commandFor_severalCommands_shouldNotBeResumable() {
        assertThat(DbtRetry.commandFor(List.of("dbt seed", "dbt run")), is(Optional.empty()));
        assertThat(DbtRetry.commandFor(List.of()), is(Optional.empty()));
    }

    @Test
    void isResumable_shouldNeedAFinishedNodeAndANodeLeftToRun() {
        assertThat(DbtRetry.isResumable(results("success", "error", "skipped")), is(true));
        assertThat(DbtRetry.isResumable(results("pass", "fail")), is(true));
        assertThat(DbtRetry.isResumable(results("success", "partial success")), is(true));

        assertThat(DbtRetry.isResumable(results("success", "warn", "no-op")), is(false));
        // dbt v2 with a project that does not compile: the valid nodes are not listed
        assertThat(DbtRetry.isResumable(results("error")), is(false));
        assertThat(DbtRetry.isResumable(results()), is(false));
        assertThat(DbtRetry.isResumable(null), is(false));
    }

    private static RunResult results(String... statuses) {
        return RunResult.builder()
            .results(Arrays.stream(statuses).<RunResult.Result> map(status -> RunResult.Result.builder().status(status).build()).toList())
            .build();
    }
}
