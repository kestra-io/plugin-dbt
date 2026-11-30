package io.kestra.plugin.dbt.models;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import io.kestra.core.models.flows.State;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

class RunResultTest {
    @Test
    void state_withSkippedStatus_shouldReturnSkipped() {
        var result = RunResult.Result.builder()
            .status("skipped")
            .build();

        assertThat(result.state(), is(State.Type.SKIPPED));
    }

    @ParameterizedTest
    @CsvSource(
        {
            "success, SUCCESS",
            "pass, SUCCESS",
            // Fusion v2.0 emits "run" for a successfully executed model
            "run, SUCCESS",
            "error, FAILED",
            "fail, FAILED",
            "runtime_error, FAILED",
            "reused, SUCCESS",
            "warn, WARNING",
            "skipped, SKIPPED"
        }
    )
    void state_allStatuses(String status, String expectedState) {
        var result = RunResult.Result.builder()
            .status(status)
            .build();

        assertThat(result.state(), is(State.Type.valueOf(expectedState)));
    }

    @Test
    void state_withUnknownStatus_shouldReturnSuccessAndBeFlaggedUnknown() {
        var result = RunResult.Result.builder().status("brand_new_status").build();

        assertThat(result.state(), is(State.Type.SUCCESS));
        assertThat(result.isKnownStatus(), is(false));
    }

    @Test
    void state_withNullStatus_shouldReturnFailed() {
        var result = RunResult.Result.builder().build();

        assertThat(result.state(), is(State.Type.FAILED));
        assertThat(result.isKnownStatus(), is(false));
    }

    @Test
    void isKnownStatus_shouldStayConsistentWithStateSwitch() {
        // Every status in the set must be handled explicitly; the sentinel proves the default branch is the only fallback.
        for (String status : RunResult.Result.KNOWN_STATUSES) {
            var result = RunResult.Result.builder().status(status).build();
            assertThat(status, result.isKnownStatus(), is(true));
        }
        assertThat(RunResult.Result.KNOWN_STATUSES, not(org.hamcrest.Matchers.hasItem("no-op")));
    }
}
