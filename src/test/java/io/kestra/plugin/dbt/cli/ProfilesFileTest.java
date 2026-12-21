package io.kestra.plugin.dbt.cli;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ProfilesFileTest {
    @Test
    void shouldReadTheProfilesOfProfilesDirOverTheWorkingDirectory() throws Exception {
        Path working = workingDirectory();

        assertThat(DbtCLI.readProfiles(working, working, List.of("dbt build --profiles-dir ci"), Map.of())).isEqualTo("ci");
        assertThat(DbtCLI.readProfiles(working, working, List.of("dbt build"), Map.of("DBT_PROFILES_DIR", "ci"))).isEqualTo("ci");
        assertThat(DbtCLI.readProfiles(working, working, List.of("dbt build"), Map.of())).isEqualTo("root");
    }

    @Test
    void shouldReadNothingWhenProfilesDirHasNoProfilesOrTheCommandsDisagree() throws Exception {
        Path working = workingDirectory();

        assertThat(DbtCLI.readProfiles(working, working, List.of("dbt build --profiles-dir missing"), Map.of())).isNull();
        assertThat(DbtCLI.readProfiles(working, working, List.of("dbt run --profiles-dir ci", "dbt test"), Map.of())).isNull();
    }

    private static Path workingDirectory() throws Exception {
        Path working = Files.createTempDirectory("dbt");
        Files.writeString(working.resolve("profiles.yml"), "root");
        Files.createDirectories(working.resolve("ci"));
        Files.writeString(working.resolve("ci/profiles.yml"), "ci");
        return working;
    }
}
