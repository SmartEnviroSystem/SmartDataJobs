package de.smartdata.jobs.pipelines;

import de.smartdata.jobs.actions.Action;
import de.smartdata.jobs.actions.ActionConfigurationException;
import de.smartdata.jobs.actions.ActionFactory;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.util.ArrayDeque;
import java.util.Set;

public class PipelineRunner {
    // Counts individual visits, including repeated visits after branches and loops.
    private static final int MAX_STEP_EXECUTIONS = 1000;

    private record Visit(String stepKey, JsonObject predecessor) {}

    public JsonObject run(PipelineDefinition graph, JsonValue input) {
        JsonObject initialInput = Json.createObjectBuilder().add("result", input).build();
        ArrayDeque<Visit> pending = new ArrayDeque<>();
        pending.addLast(new Visit(graph.entryStep, initialInput));
        int scheduledSteps = 1;

        JsonArrayBuilder outputs = Json.createArrayBuilder();
        JsonArrayBuilder failures = Json.createArrayBuilder();
        while (!pending.isEmpty()) {
            Visit visit = pending.removeFirst();
            String stepKey = visit.stepKey();
            PipelineDefinition.Step step = graph.step(stepKey);
            JsonObject result = executeAction(step, visit.predecessor());
            boolean failed = isFailure(result);
            Set<String> successors = graph.successors(stepKey, failed);

            if (successors.isEmpty()) {
                JsonArrayBuilder destination = failed ? failures : outputs;
                destination.add(stepResult(stepKey, result));
                continue;
            }
            if (successors.size() > MAX_STEP_EXECUTIONS - scheduledSteps) {
                String message = "Pipeline exceeded " + MAX_STEP_EXECUTIONS + " scheduled steps";
                failures.add(stepResult(stepKey, error("STEP_LIMIT", message)));
                break;
            }

            JsonObject predecessor = stepResult(stepKey, result).add("params", step.params()).build();
            for (String target : successors) {
                pending.addLast(new Visit(target, predecessor));
            }
            scheduledSteps += successors.size();
        }

        JsonArray unhandledFailures = failures.build();
        return Json.createObjectBuilder()
                .add("state", unhandledFailures.isEmpty() ? "finished" : "failed")
                .add("outputs", outputs)
                .add("failures", unhandledFailures)
                .build();
    }

    private static JsonObject executeAction(PipelineDefinition.Step step, JsonObject predecessor) {
        try {
            Action action = ActionFactory.create(step.actionName());
            action.setPreJobsInfo(predecessor);
            action.setParams(step.params());
            JsonObject result = action.call();
            return result == null ? error("EMPTY_RESULT", "Action returned no JSON object") : result;
        } catch (ActionConfigurationException | RuntimeException ex) {
            String message = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
            return error("ACTION_FAILED", message);
        }
    }

    // Actions with an explicit state take precedence over the older status and error fields.
    private static boolean isFailure(JsonObject result) {
        if (result.get("state") instanceof JsonString state) {
            return "failed".equals(state.getString()) || "error".equals(state.getString());
        }
        if (result.get("status") instanceof JsonNumber status && status.intValue() >= 400) {
            return true;
        }
        return result.containsKey("error") && !result.isNull("error");
    }

    private static JsonObjectBuilder stepResult(String stepKey, JsonObject result) {
        return Json.createObjectBuilder().add("step", stepKey).add("result", result);
    }

    private static JsonObject error(String code, String message) {
        JsonObjectBuilder cause = Json.createObjectBuilder().add("code", code).add("message", message);
        return Json.createObjectBuilder().add("state", "failed").add("error", cause).build();
    }
}
