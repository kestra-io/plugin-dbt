package io.kestra.plugin.dbt.models;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonIgnore;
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

        // Single source of truth for known statuses; anything absent falls back to SUCCESS in state().
        private static final Map<String, State.Type> STATUS_STATES = Map.ofEntries(
            Map.entry("error", State.Type.FAILED),
            Map.entry("fail", State.Type.FAILED),
            Map.entry("runtime_error", State.Type.FAILED),
            // dbt writes "runtime error" with a space (NodeStatus.RuntimeErr)
            Map.entry("runtime error", State.Type.FAILED),
            Map.entry("warn", State.Type.WARNING),
            Map.entry("skipped", State.Type.SKIPPED),
            Map.entry("success", State.Type.SUCCESS),
            Map.entry("pass", State.Type.SUCCESS),
            // Fusion v2.0 emits "run" for a successfully executed model
            Map.entry("run", State.Type.SUCCESS),
            // dbt build reports nodes with nothing to run, such as exposures, as "no-op"
            Map.entry("no-op", State.Type.SUCCESS),
            // dbt state-aware orchestration marks up-to-date nodes as "reused"; SKIPPED would wrongly suggest an upstream failure
            Map.entry("reused", State.Type.SUCCESS)
        );

        @JsonIgnore
        public boolean isKnownStatus() {
            return this.status != null && STATUS_STATES.containsKey(this.status);
        }

        public State.Type state() {
            if (this.status == null)
                return State.Type.FAILED;
            // Unknown statuses fall back to SUCCESS; ResultParser warns about them.
            return STATUS_STATES.getOrDefault(this.status, State.Type.SUCCESS);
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
