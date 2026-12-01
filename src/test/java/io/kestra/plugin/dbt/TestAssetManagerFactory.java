package io.kestra.plugin.dbt;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import io.kestra.core.assets.AssetEmitContext;
import io.kestra.core.assets.AssetManagerFactory;
import io.kestra.core.models.executions.TaskRun;
import io.kestra.core.runners.AssetEmit;
import io.kestra.core.runners.AssetEmitter;
import io.kestra.core.runners.RunContext;

import io.micronaut.context.annotation.Replaces;
import jakarta.inject.Singleton;

@Singleton
@Replaces(AssetManagerFactory.class)
public class TestAssetManagerFactory extends AssetManagerFactory {
    private final List<AssetEmit> allEmitted = Collections.synchronizedList(new ArrayList<>());
    private final List<EmittedFor> allEmittedFor = Collections.synchronizedList(new ArrayList<>());

    @Override
    public AssetEmitter of(RunContext runContext, AssetEmitContext context, boolean enable) {
        return new TrackingAssetEmitter(allEmitted, allEmittedFor);
    }

    public record EmittedFor(TaskRun taskRun, AssetEmit assetEmit) {
    }

    /** All assets emitted on behalf of dynamic task runs, as sent once the attempt ends. */
    public List<EmittedFor> allEmittedFor() {
        return List.copyOf(allEmittedFor);
    }

    /** All assets emitted across all RunContexts (for runner/integration tests). */
    public List<AssetEmit> allEmitted() {
        return List.copyOf(allEmitted);
    }

    public void clear() {
        allEmitted.clear();
        allEmittedFor.clear();
    }

    private static final class TrackingAssetEmitter implements AssetEmitter {
        private final List<AssetEmit> shared;
        private final List<AssetEmit> local = new ArrayList<>();

        private final List<EmittedFor> sharedFor;

        TrackingAssetEmitter(List<AssetEmit> shared, List<EmittedFor> sharedFor) {
            this.shared = shared;
            this.sharedFor = sharedFor;
        }

        // Not part of emitted(), as in the core contract: it belongs to the dynamic task run.
        @Override
        public void emitFor(TaskRun dynamicTaskRun, AssetEmit assetEmit) {
            sharedFor.add(new EmittedFor(dynamicTaskRun, assetEmit));
        }

        @Override
        public void emit(AssetEmit assetEmit) {
            local.add(assetEmit);
            shared.add(assetEmit);
        }

        @Override
        public List<AssetEmit> emitted() {
            return List.copyOf(local);
        }
    }
}
