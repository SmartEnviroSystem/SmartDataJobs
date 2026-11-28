package de.smartdata.jobs.services;

import de.smartdata.jobs.pipelines.PipelineDefinition;
import de.smartdata.jobs.pipelines.PipelineRunner;
import de.smartdata.jobs.pipelines.PipelineStartException;
import de.smartdata.jobs.pipelines.PipelineStartException.Reason;
import de.smartdata.jobs.pipelines.PipelineStore;
import jakarta.json.Json;
import jakarta.json.JsonObject;
import jakarta.json.JsonValue;
import java.sql.SQLException;
import java.util.function.BooleanSupplier;

/** Starts a run from a single validated snapshot of a stored pipeline. */
public final class PipelineService {
    private final PipelineStore store;
    private final PipelineRunner runner;

    public PipelineService() {
        this(new PipelineStore(), new PipelineRunner());
    }

    PipelineService(PipelineStore store, PipelineRunner runner) {
        this.store = store;
        this.runner = runner;
    }

    public JsonObject run(long pipelineId, JsonValue input, BooleanSupplier mayRunPython)
            throws PipelineStartException {
        PipelineDefinition graph = loadDefinition(pipelineId);
        if (graph.usesPython() && !mayRunPython.getAsBoolean()) {
            throw new PipelineStartException(Reason.FORBIDDEN, "Python execution permission required");
        }

        JsonObject result = runner.run(graph, input);
        return Json.createObjectBuilder(result).add("pipelineId", pipelineId).build();
    }

    private PipelineDefinition loadDefinition(long pipelineId) throws PipelineStartException {
        JsonValue definition;
        try {
            definition = store.load(pipelineId).orElseThrow(() ->
                    new PipelineStartException(Reason.PIPELINE_NOT_FOUND, "Unknown pipeline " + pipelineId));
        } catch (SQLException ex) {
            throw new PipelineStartException(Reason.STORAGE_UNAVAILABLE, "Could not load the pipeline definition", ex);
        }

        try {
            return PipelineDefinition.parse(definition);
        } catch (IllegalArgumentException ex) {
            throw new PipelineStartException(Reason.INVALID_DEFINITION, ex.getMessage(), ex);
        }
    }
}
