package io.kestra.plugin.dbt.cli;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.core.runner.Process;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ShellQuoteTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void quote_shouldEscapeSingleQuote() {
        assertThat(ShellQuote.quote("a'b"), is("'a'\\''b'"));
    }

    @Test
    void quoteWords_shouldSplitOnWhitespaceAndQuoteEachToken() {
        assertThat(ShellQuote.quoteWords("model_a  model_b"), is("'model_a' 'model_b'"));
        assertThat(ShellQuote.quoteWords("$(id)"), is("'$(id)'"));
    }

    @Test
    void run_shouldPassInjectionValuesAsLiteralArguments() throws Exception {
        var task = Build.builder()
            .id(IdUtils.create())
            .type(Build.class.getName())
            .taskRunner(Process.instance())
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var workingDir = runContext.workingDir().path(true);

        var marker = workingDir.resolve("marker");
        // {{ 7 * 7 }} guards against the command being rendered by Pebble a second time (AbstractDbt)
        var payload = "x$(touch " + marker + ");`touch " + marker + "`;touch " + marker + ";'\"{{ 7 * 7 }}";
        var script = workingDir.resolve("argdump.sh");
        Files.writeString(script, "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > \"$(dirname \"$0\")/args.txt\"\n");
        Files.setPosixFilePermissions(script, PosixFilePermissions.fromString("rwxr-xr-x"));

        var built = Build.builder()
            .id(IdUtils.create())
            .type(Build.class.getName())
            .taskRunner(Process.instance())
            .dbtPath(Property.ofValue(script.toString()))
            .target(Property.ofValue(payload))
            .selector(Property.ofValue(payload))
            .select(Property.ofValue(List.of("model_a model_b", payload.replace(" ", "_"))))
            .exclude(Property.ofValue(List.of("tag:x")))
            .projectDir(Property.ofValue("proj" + payload.replace(" ", "_") + "/"))
            .build();

        var output = built.run(runContext);

        assertThat(output.getExitCode(), is(0));
        assertFalse(Files.exists(marker), "payload must not be evaluated by the shell");

        var args = Files.readAllLines(workingDir.resolve("args.txt"));
        assertThat(args.contains("--target"), is(true));
        assertThat(args.get(args.indexOf("--target") + 1), is(payload));
        assertThat(args.get(args.indexOf("--selector") + 1), is(payload));
        // a multi-selector item still yields two arguments
        var select = args.indexOf("--select");
        assertThat(args.get(select + 1), is("model_a"));
        assertThat(args.get(select + 2), is("model_b"));
        assertThat(args.get(args.indexOf("--exclude") + 1), is("tag:x"));
        assertThat(args.get(args.indexOf("--profiles-dir") + 1), is(not(containsString("$"))));
        assertThat(args.get(args.indexOf("--project-dir") + 1), containsString("proj" + payload.replace(" ", "_")));
    }

    @Test
    void setup_shouldNotPutRequirementsOrPathsUnquotedInShell() throws Exception {
        var setup = Setup.builder()
            .id(IdUtils.create())
            .type(Setup.class.getName())
            .taskRunner(Process.instance())
            .pythonPath("true")
            .beforeCommands(
                Property.ofValue(
                    List.of("mkdir -p bin && printf '#!/bin/sh\\n[ \"$2\" = -r ] && cat \"$3\" >> pip.log; exit 0\\n' > bin/pip && chmod +x bin/pip")
                )
            )
            .requirements(Property.ofValue(List.of("dbt-core; $(touch marker)", "--extra-index-url https://x.invalid/simple")))
            .profiles(Property.ofValue(Map.of("target", "dev")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, setup, Map.of());

        setup.run(runContext);

        var wd = runContext.workingDir().path();
        assertFalse(Files.exists(wd.resolve("marker")));
        var log = Files.readString(wd.resolve(Path.of("pip.log")));
        assertThat(log, containsString("dbt-core; $(touch marker)"));
        assertThat(log, containsString("--extra-index-url https://x.invalid/simple"));
    }

    @Test
    void run_shouldRejectBlankDbtPath() throws Exception {
        var built = Build.builder()
            .id(IdUtils.create())
            .type(Build.class.getName())
            .taskRunner(Process.instance())
            .dbtPath(Property.ofValue("  "))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, built, Map.of());

        var e = assertThrows(IllegalArgumentException.class, () -> built.run(runContext));
        assertThat(e.getMessage(), containsString("dbtPath"));
    }

    @Test
    void setup_shouldRejectBlankPythonPath() throws Exception {
        var setup = Setup.builder()
            .id(IdUtils.create())
            .type(Setup.class.getName())
            .taskRunner(Process.instance())
            .pythonPath("  ")
            .requirements(Property.ofValue(List.of("dbt-core")))
            .profiles(Property.ofValue(Map.of("target", "dev")))
            .build();
        var runContext = TestsUtils.mockRunContext(runContextFactory, setup, Map.of());

        var e = assertThrows(IllegalArgumentException.class, () -> setup.run(runContext));
        assertThat(e.getMessage(), containsString("pythonPath"));
    }
}
