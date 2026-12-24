package io.kestra.plugin.dbt.cli;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import io.kestra.core.models.flows.State;
import io.kestra.plugin.dbt.models.RunResult;

/** Decides when a failed dbt command can be resumed with {@code dbt retry}, and builds that command. */
final class DbtRetry {
    private static final Set<String> RESUMABLE_COMMANDS = Set.of("build", "run", "test", "seed", "snapshot");

    // dbt retry does not recover these from run_results.json on every dbt version, so they are passed again.
    private static final Set<String> KEPT_OPTIONS = Set.of(
        "--project-dir", "--profiles-dir", "--profile", "--target", "-t", "--vars", "--threads",
        "--log-format", "--log-level", "--log-path"
    );
    private static final Set<String> KEPT_FLAGS = Set.of("--debug", "-d", "--quiet", "-q", "--no-version-check");

    // The nodes to run and the full refresh come from run_results.json, and dbt retry rejects some of these.
    private static final Set<String> DROPPED_OPTIONS = Set.of(
        "--select", "-s", "--models", "-m", "--exclude", "--selector", "--resource-type", "--exclude-resource-type"
    );
    private static final Set<String> DROPPED_FLAGS = Set.of("--full-refresh", "-f");

    private static final String SHELL_OPERATORS = ";|&<>()`#\n";

    private DbtRetry() {
    }

    /**
     * The {@code dbt retry} command that resumes the given commands, or empty when they must run again in full: more
     * than one command, a shell expression, or an option that {@code dbt retry} may not apply the same way.
     */
    static Optional<String> commandFor(List<String> commands) {
        if (commands.size() != 1) {
            return Optional.empty();
        }

        var words = splitWords(commands.getFirst().trim());
        if (words.size() < 2 || !"dbt".equals(words.getFirst()) || !RESUMABLE_COMMANDS.contains(words.get(1))) {
            return Optional.empty();
        }

        var retry = new ArrayList<>(List.of("dbt", "retry"));
        var i = 2;
        while (i < words.size()) {
            var word = words.get(i++);
            var name = word.startsWith("--") && word.contains("=") ? word.substring(0, word.indexOf('=')) : word;
            var hasInlineValue = !name.equals(word);

            if (KEPT_OPTIONS.contains(name)) {
                retry.add(word);
                if (!hasInlineValue) {
                    if (i == words.size()) {
                        return Optional.empty();
                    }
                    retry.add(words.get(i++));
                }
            } else if (KEPT_FLAGS.contains(word)) {
                retry.add(word);
            } else if (DROPPED_OPTIONS.contains(name)) {
                // these accept several values: `--select model_a model_b`
                while (!hasInlineValue && i < words.size() && !words.get(i).startsWith("-")) {
                    i++;
                }
            } else if (!DROPPED_FLAGS.contains(word)) {
                return Optional.empty();
            }
        }
        return Optional.of(String.join(" ", retry));
    }

    /**
     * Whether resuming from these results is safe. At least one node must be left to run, and at least one must have
     * finished: when a project does not compile, dbt v2 only lists the invalid nodes, so resuming would skip the others.
     */
    static boolean isResumable(RunResult runResult) {
        if (runResult == null || runResult.getResults() == null) {
            return false;
        }
        return runResult.getResults().stream().anyMatch(DbtRetry::isLeftToRun)
            && runResult.getResults().stream().anyMatch(result -> !isLeftToRun(result));
    }

    private static boolean isLeftToRun(RunResult.Result result) {
        return result.state() == State.Type.FAILED || "skipped".equals(result.getStatus()) || "partial success".equals(result.getStatus());
    }

    // Keeps quotes and escapes, so each word can go back into a shell command. Empty when the command is more than plain words.
    private static List<String> splitWords(String command) {
        var words = new ArrayList<String>();
        var word = new StringBuilder();
        char quote = 0;
        for (var i = 0; i < command.length(); i++) {
            var c = command.charAt(i);
            if (c == '\\' && quote != '\'' && i + 1 < command.length()) {
                word.append(c).append(command.charAt(++i));
            } else if (quote != 0) {
                word.append(c);
                quote = c == quote ? 0 : quote;
            } else if (c == '\'' || c == '"') {
                word.append(c);
                quote = c;
            } else if (SHELL_OPERATORS.indexOf(c) >= 0) {
                return List.of();
            } else if (Character.isWhitespace(c)) {
                if (!word.isEmpty()) {
                    words.add(word.toString());
                    word.setLength(0);
                }
            } else {
                word.append(c);
            }
        }
        if (quote != 0) {
            return List.of();
        }
        if (!word.isEmpty()) {
            words.add(word.toString());
        }
        return words;
    }
}
