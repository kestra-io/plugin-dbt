package io.kestra.plugin.dbt.models;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import io.kestra.core.models.flows.State;

import lombok.Value;
import lombok.experimental.SuperBuilder;
import lombok.extern.jackson.Jacksonized;

@Value
@Jacksonized
@SuperBuilder
@JsonIgnoreProperties(ignoreUnknown = true)
public class RunResult {
    List<Result> results;

    @JsonProperty("elapsed_time")
    Double elapsedTime;

    Map<String, Object> args;

    @Value
    @Jacksonized
    @SuperBuilder
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Result {
        String status;

        List<Timing> timing;

        @JsonProperty("thread_id")
        String threadId;

        @JsonProperty("execution_time")
        Double executionTime;

        @JsonProperty("adapter_response")
        Map<String, String> adapterResponse;

        String message;

        Integer failures;

        @JsonProperty("unique_id")
        String uniqueId;

        // Must stay in sync with the switch in state(); RunResultTest guards it.
        static final Set<String> KNOWN_STATUSES = Set.of("error", "fail", "runtime_error", "warn", "skipped", "success", "pass", "run", "reused");

        public boolean isKnownStatus() {
            return this.status != null && KNOWN_STATUSES.contains(this.status);
        }

        public State.Type state() {
            if (this.status == null)
                return State.Type.FAILED;
            return switch (this.status) {
                case "error", "fail", "runtime_error" -> State.Type.FAILED;
                case "warn" -> State.Type.WARNING;
                case "skipped" -> State.Type.SKIPPED;
                // Fusion v2.0 emits "run" for a successfully executed model
                case "success", "pass", "run" -> State.Type.SUCCESS;
                // dbt state-aware orchestration marks up-to-date nodes as "reused"; SKIPPED would wrongly suggest an upstream failure
                case "reused" -> State.Type.SUCCESS;
                // Unknown statuses must not fail a run whose success is decided by the job status / exit code;
                // ResultParser warns about them via isKnownStatus()
                default -> State.Type.SUCCESS;
            };
        }
    }

    @Value
    @Jacksonized
    @SuperBuilder
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Timing {
        String name;

        @JsonProperty("started_at")
        Instant startedAt;

        @JsonProperty("completed_at")
        Instant completedAt;
    }
}
