package io.kestra.plugin.dbt.cli;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;

import io.kestra.core.runners.RunContext;

final class DbtArtifacts {
    private DbtArtifacts() {
    }

    static void restoreIfCaptured(RunContext runContext, File artifact, Map<String, URI> outputFiles) {
        if (artifact.exists() || outputFiles == null) {
            return;
        }

        var workingDir = runContext.workingDir().path();
        var artifactPath = artifact.toPath().normalize();
        if (!artifactPath.startsWith(workingDir)) {
            return;
        }

        var captured = outputFiles.get(workingDir.relativize(artifactPath).toString().replace('\\', '/'));
        if (captured == null) {
            return;
        }

        // capturing an output file deletes the local copy, so re-fetch it from storage
        try (var is = runContext.storage().getFile(captured)) {
            Files.createDirectories(artifactPath.getParent());
            Files.copy(is, artifactPath, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException | RuntimeException e) {
            runContext.logger().warn("Unable to restore the captured dbt artifact '{}', it will not be parsed", artifact.getName(), e);
        }
    }

    /**
     * Whether {@code path}, once symbolic links are followed, stays inside {@code workingDir}. Works on a path that does
     * not exist yet by checking its deepest existing ancestor.
     */
    static boolean isInsideWorkingDir(Path workingDir, Path path) throws IOException {
        var existing = path.toAbsolutePath().normalize();
        while (!Files.exists(existing, LinkOption.NOFOLLOW_LINKS)) {
            existing = existing.getParent();
        }
        try {
            return existing.toRealPath().startsWith(workingDir.toRealPath());
        } catch (NoSuchFileException dangling) {
            return false;
        }
    }
}
