package io.kestra.plugin.dbt.cli;

import java.util.Arrays;
import java.util.stream.Collectors;

/** Quotes values for a {@code /bin/sh -c} command line. */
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
