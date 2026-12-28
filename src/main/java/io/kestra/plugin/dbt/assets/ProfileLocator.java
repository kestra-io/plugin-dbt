package io.kestra.plugin.dbt.assets;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.PebbleUtil;
import io.kestra.plugin.dbt.cli.DbtInvocations;

/**
 * Reads, from {@code profiles.yml}, where dbt connects: the profile picked by {@code --profile}, {@code DBT_PROFILE},
 * {@code dbt_project.yml} or the only one, and its target picked by {@code --target}, {@code DBT_TARGET} or its default.
 * A value that is an {@code env_var(...)}, optionally piped to {@code as_number}, {@code int} or {@code string}, is read from the task's
 * environment only, its default being ignored since the variable may be set elsewhere (the image, a script, the worker). A value that
 * cannot be resolved that way makes the target unknown, as it is when the commands that build or test pick different profiles or targets,
 * a command picking none counting as picking the default.
 */
public final class ProfileLocator {
    private static final Pattern ENV_VAR = Pattern.compile(
        "^\\{\\{\\s*env_var\\(\\s*['\"]([^'\"]+)['\"]\\s*(?:,\\s*['\"][^'\"]*['\"]\\s*)?\\)\\s*(?:\\|\\s*(?:as_number|int|string)\\s*)*}}$"
    );
    private static final Pattern TARGET_FLAG = Pattern.compile("(?:^|\\s)(?:--target|-t)(?:\\s+|=)(\\S+)");
    private static final Pattern PROFILE_FLAG = Pattern.compile("(?:^|\\s)--profile(?:\\s+|=)(\\S+)");

    private ProfileLocator() {
    }

    /**
     * @param host the server host; the account for Snowflake and the project for BigQuery
     * @param database {@code null} for BigQuery
     */
    public record Target(String system, String host, String port, String database) {
    }

    /**
     * @param profiles the content of {@code profiles.yml}
     * @param projectDirectory where {@code dbt_project.yml} is, to read the profile it names
     * @param commands the dbt commands, for {@code --profile} and {@code --target}
     * @param env the environment the commands run with
     */
    @SuppressWarnings("unchecked")
    public static Optional<Target> locate(String profiles, Path projectDirectory, List<String> commands, Map<String, String> env) {
        if (profiles == null || profiles.isBlank()) {
            return Optional.empty();
        }
        try {
            List<String> connecting = DbtInvocations.parse(commands).stream()
                .filter(DbtInvocations.Invocation::connects)
                .map(DbtInvocations.Invocation::text)
                .toList();
            Set<String> profileNames = flagValues(PROFILE_FLAG, connecting, envValue(env, "DBT_PROFILE"));
            if (profileNames.size() > 1) {
                return Optional.empty();
            }
            Map<String, Object> all = JacksonMapper.ofYaml().readValue(profiles, Map.class);
            Map<String, Object> profile = profile(all, projectDirectory, profileNames.isEmpty() ? envValue(env, "DBT_PROFILE") : profileNames.iterator().next());
            if (profile == null || !(profile.get("outputs") instanceof Map<?, ?> outputs)) {
                return Optional.empty();
            }
            String defaultTarget = Optional.ofNullable(envValue(env, "DBT_TARGET")).orElseGet(() -> resolve(profile.get("target"), env));
            Set<String> targetNames = flagValues(TARGET_FLAG, connecting, defaultTarget);
            if (targetNames.size() > 1) {
                return Optional.empty();
            }
            String targetName = targetNames.isEmpty() ? defaultTarget : targetNames.iterator().next();
            if (targetName == null || !(outputs.get(targetName) instanceof Map<?, ?> output)) {
                return Optional.empty();
            }
            return target((Map<String, Object>) output, env);
        } catch (IOException | RuntimeException e) {
            return Optional.empty();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> profile(Map<String, Object> all, Path projectDirectory, String name) throws IOException {
        if (name != null) {
            return all.get(name) instanceof Map<?, ?> named ? (Map<String, Object>) named : null;
        }
        Path project = projectDirectory == null ? null : projectDirectory.resolve("dbt_project.yml");
        if (project != null && Files.exists(project)) {
            Map<String, Object> dbtProject = JacksonMapper.ofYaml().readValue(Files.readString(project), Map.class);
            if (dbtProject.get("profile") instanceof String projectProfile) {
                return all.get(projectProfile) instanceof Map<?, ?> named ? (Map<String, Object>) named : null;
            }
        }
        List<Object> profiles = all.entrySet().stream().filter(entry -> !"config".equals(entry.getKey())).map(Map.Entry::getValue).toList();
        return profiles.size() == 1 && profiles.getFirst() instanceof Map<?, ?> only ? (Map<String, Object>) only : null;
    }

    private static Set<String> flagValues(Pattern flag, List<String> invocations, String fallback) {
        Set<String> values = new HashSet<>();
        for (String invocation : invocations) {
            Matcher matcher = flag.matcher(invocation);
            values.add(matcher.find() ? matcher.group(1) : fallback);
        }
        return values;
    }

    private static String envValue(Map<String, String> env, String name) {
        String value = env == null ? null : env.get(name);
        return value == null || value.isBlank() ? null : value.trim();
    }

    private static Optional<Target> target(Map<String, Object> output, Map<String, String> env) {
        Values values = new Values(output, env);
        String type = values.get("type");
        if (type == null) {
            return Optional.empty();
        }
        String system = type.toLowerCase(Locale.ROOT);
        String host;
        String port = values.get("port");
        String database;
        switch (system) {
            case "snowflake" -> {
                host = values.get("account");
                database = values.get("database");
            }
            case "bigquery" -> {
                host = first(values.get("project"), values.get("database"));
                database = null;
            }
            case "sqlserver", "synapse", "fabric" -> {
                host = first(values.get("server"), values.get("host"));
                database = values.get("database");
            }
            case "mysql", "mariadb" -> {
                host = first(values.get("server"), values.get("host"));
                database = first(values.get("database"), values.get("schema"));
            }
            default -> {
                host = values.get("host");
                database = first(values.get("dbname"), values.get("database"));
            }
        }
        return host == null || values.unresolved ? Optional.empty() : Optional.of(new Target(system, host, port, database));
    }

    /** @return the value, {@code null} when absent or when it cannot be resolved: Jinja other than one {@code env_var(...)}, or a variable the env lacks */
    private static String resolve(Object value, Map<String, String> env) {
        if (value == null) {
            return null;
        }
        String text = value.toString().trim();
        Matcher matcher = ENV_VAR.matcher(text);
        if (matcher.matches()) {
            return envValue(env, matcher.group(1));
        }
        return PebbleUtil.containsOpeningBlockDelimiter(text) || text.isEmpty() ? null : text;
    }

    private static String first(String value, String fallback) {
        return value != null ? value : fallback;
    }

    // A field the output sets but that cannot be resolved makes the whole target unknown, rather than one recorded at a wrong address.
    private static final class Values {
        private final Map<String, Object> output;
        private final Map<String, String> env;
        private boolean unresolved;

        private Values(Map<String, Object> output, Map<String, String> env) {
            this.output = output;
            this.env = env;
        }

        private String get(String key) {
            Object value = output.get(key);
            String resolved = resolve(value, env);
            if (value != null && resolved == null) {
                unresolved = true;
            }
            return resolved;
        }
    }
}
