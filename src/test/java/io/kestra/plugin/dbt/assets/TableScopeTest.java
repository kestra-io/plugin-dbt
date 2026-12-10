package io.kestra.plugin.dbt.assets;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.zip.ZipFile;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.assets.DatabaseLocator;
import io.kestra.core.serializers.JacksonMapper;

import static org.assertj.core.api.Assertions.assertThat;

class TableScopeTest {
    @Test
    @SuppressWarnings("unchecked")
    void shouldBuildTheDatabaseIdsOfTheSharedVectorsFromTheProfileAndTheAddressTheTablesRecord() throws IOException {
        for (Map<String, String> vector : (List<Map<String, String>>) sharedVectors().get("databases")) {
            TableScope scope = new TableScope(null, new ProfileLocator.Target(vector.get("system"), vector.get("host"), vector.get("port"), vector.get("database")));

            Optional<String> id = scope.databaseId(null);

            String fullId = vector.get("fullId");
            if (fullId == null) {
                assertThat(id).as("%s", vector).isEmpty();
                continue;
            }
            assertThat(id).as("%s", vector).contains(vector.getOrDefault("id", fullId));
            if (DatabaseLocator.isHostSystem(vector.get("system"))) {
                Optional<String> rebuilt = DatabaseLocator.placeholderId(vector.get("system"), scope.host().orElse(null), scope.port().orElse(null), scope.database(null).orElse(null));
                assertThat(rebuilt).as("%s", vector).isEqualTo(id);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> sharedVectors() throws IOException {
        try (ZipFile jar = new ZipFile(System.getProperty("kestra.core.tests.jar")); InputStream file = jar.getInputStream(jar.getEntry("locator/vectors.json"))) {
            return JacksonMapper.ofJson().readValue(file, Map.class);
        }
    }
}
