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

    static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    // split so a multi-word dbtPath and multi-selector items stay separate arguments

    static String quoteWords(String value) {
        return Arrays.stream(value.trim().split("\\s+"))
            .filter(word -> !word.isEmpty())
            .map(ShellQuote::quote)
            .collect(Collectors.joining(" "));
    }
}
