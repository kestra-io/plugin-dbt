package io.kestra.plugin.dbt.cli;

import java.util.Arrays;
import java.util.stream.Collectors;

/**
 * Quoting helpers for values rendered into a {@code /bin/sh -c} command line, so shell syntax in a
 * value stays literal instead of being evaluated.
 */
final class ShellQuote {
    private ShellQuote() {
    }

    /** Quotes the whole value as a single shell word. */
    static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    /**
     * Splits the value on whitespace and quotes each token, so a space still separates arguments
     * (e.g. {@code uv run dbt}, or several dbt selectors) while shell syntax stays literal.
     */
    static String quoteWords(String value) {
        return Arrays.stream(value.trim().split("\\s+"))
            .filter(word -> !word.isEmpty())
            .map(ShellQuote::quote)
            .collect(Collectors.joining(" "));
    }
}
