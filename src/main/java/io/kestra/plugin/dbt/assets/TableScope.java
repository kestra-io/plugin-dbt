package io.kestra.plugin.dbt.assets;

import java.util.Optional;

import io.kestra.core.models.assets.Asset;
import io.kestra.core.models.assets.AssetAddresses;
import io.kestra.core.models.assets.DatabaseLocator;

import jakarta.annotation.Nullable;

/**
 * The Database the tables of a run belong to: the one the task names, or the one its profile connects to. A model built
 * in another database than the profile's, as on Snowflake and BigQuery, belongs to that database on the same server.
 *
 * @param databaseAsset the id the task names, which wins over the profile
 * @param target where the profile connects, {@code null} when unknown
 */
public record TableScope(@Nullable String databaseAsset, @Nullable ProfileLocator.Target target) {
    public static final TableScope NONE = new TableScope(null, null);

    /** @return the host the profile connects to, as the database id holds it; empty when the task names the database */
    public Optional<String> host() {
        if (!isLocatedByProfile() || target.host() == null || target.host().isBlank()) {
            return Optional.empty();
        }
        return Optional.of(AssetAddresses.normalizeHost(target.host()));
    }

    /** @return the port the profile connects to, as the database id holds it: empty when it is the engine's default */
    public Optional<String> port() {
        return isLocatedByProfile() ? DatabaseLocator.port(target.system(), target.port()) : Optional.empty();
    }

    /** @return the database a node is built in: its own, else the one the profile connects to */
    public Optional<String> database(@Nullable String nodeDatabase) {
        if (nodeDatabase != null && !nodeDatabase.isBlank()) {
            return Optional.of(nodeDatabase);
        }
        return Optional.ofNullable(target).map(ProfileLocator.Target::database).filter(database -> !database.isBlank());
    }

    public Optional<String> databaseId(@Nullable String nodeDatabase) {
        if (databaseAsset != null && !databaseAsset.isBlank()) {
            return Optional.of(Asset.normalizeId(databaseAsset.trim()));
        }
        if (target == null) {
            return Optional.empty();
        }
        boolean hasNodeDatabase = nodeDatabase != null && !nodeDatabase.isBlank();
        if ("bigquery".equals(DatabaseLocator.prefix(target.system()))) {
            return DatabaseLocator.placeholderId(target.system(), hasNodeDatabase ? nodeDatabase : target.host(), null, null);
        }
        return DatabaseLocator.placeholderId(target.system(), target.host(), target.port(), database(nodeDatabase).orElse(null));
    }

    private boolean isLocatedByProfile() {
        return (databaseAsset == null || databaseAsset.isBlank()) && target != null;
    }
}
