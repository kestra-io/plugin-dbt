package io.kestra.plugin.dbt.cli;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractRun extends AbstractDbt {
    @Schema(
        title = "Specify the number of threads to use while executing models"
    )
    Property<Integer> thread;

    @Builder.Default
    @Schema(
        title = "Whether dbt will drop incremental models and fully-recalculate the incremental table " +
            "from the model definition"
    )
    Property<Boolean> fullRefresh = Property.ofValue(Boolean.FALSE);

    @Schema(
        title = "Which target to load for the given profile",
        description = """
            The value is passed literally: shell syntax is not evaluated."""
    )
    Property<String> target;

    @Schema(
        title = "The selector name to use, as defined in selectors.yml",
        description = """
            Prior to v1.6.2, this property incorrectly passed the `target` value to `--selector` instead of the selector \
            value — if your flow relied on that broken behavior, update it to use the `target` property instead. \
            The value is passed literally: shell syntax is not evaluated."""
    )
    Property<String> selector;

    @Schema(
        title = "List of nodes to include",
        description = """
            Each item is split on whitespace into separate arguments, so a space inside one selector (such as `path:models/my dir`) is not supported. \
            Values are passed literally: shell syntax and self-quoted selectors such as `'path:models/*'` are not evaluated, so do not add quotes."""
    )
    Property<List<String>> select;

    @Schema(
        title = "List of models to exclude",
        description = """
            Each item is split on whitespace into separate arguments, so a space inside one selector (such as `path:models/my dir`) is not supported. \
            Values are passed literally: shell syntax and self-quoted selectors are not evaluated, so do not add quotes."""
    )
    Property<List<String>> exclude;

    abstract protected String dbtCommand();

    @Override
    protected java.util.List<String> dbtCommands(RunContext runContext) throws IllegalVariableEvaluationException {
        java.util.List<String> commands = new ArrayList<>(
            java.util.List.of(
                this.dbtCommand(),
                "--profiles-dir \"$WORKING_DIR/.profile\""
            )
        );

        if (runContext.render(this.thread).as(Integer.class).isPresent()) {
            commands.add("--threads " + runContext.render(this.thread).as(Integer.class).get());
        }

        if (runContext.render(this.fullRefresh).as(Boolean.class).orElse(false)) {
            commands.add("--full-refresh");
        }

        if (runContext.render(this.target).as(String.class).isPresent()) {
            commands.add("--target " + ShellQuote.quote(runContext.render(this.target).as(String.class).get()));
        }

        if (runContext.render(this.selector).as(String.class).isPresent()) {
            commands.add("--selector " + ShellQuote.quote(runContext.render(this.selector).as(String.class).get()));
        }

        if (!runContext.render(this.select).asList(String.class).isEmpty()) {
            commands.add("--select " + quoteWords(runContext.render(this.select).asList(String.class)));
        }

        if (!runContext.render(this.exclude).asList(String.class).isEmpty()) {
            commands.add("--exclude " + quoteWords(runContext.render(this.exclude).asList(String.class)));
        }

        return commands;
    }

    private static String quoteWords(List<String> items) {
        return items.stream().map(ShellQuote::quoteWords).filter(w -> !w.isEmpty()).collect(Collectors.joining(" "));
    }
}
