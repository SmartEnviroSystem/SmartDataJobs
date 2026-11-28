package de.smartdata.jobs.pipelines;

import de.smartdata.jobs.actions.ActionFactory;
import de.smartdata.jobs.actions.PythonAction;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** One snapshot of a stored graph, validated before any action executes. */
public final class PipelineDefinition {
    record Step(String actionName, JsonObject params) {}
    private record Exit(String stepKey, String outcome) {}

    final String entryStep;
    private final Map<String, Step> steps;
    private final Map<Exit, Set<String>> connections;

    private PipelineDefinition(String entryStep, Map<String, Step> steps, Map<Exit, Set<String>> connections) {
        this.entryStep = entryStep;
        this.steps = steps;
        this.connections = connections;
    }

    public static PipelineDefinition parse(JsonValue value) {
        JsonObject graph = requireObject(value, "definition");
        String entry = requireString(graph, "entry");
        Map<String, Step> steps = parseSteps(requireObject(graph.get("steps"), "steps"));
        if (!steps.containsKey(entry)) {
            throw new IllegalArgumentException("Unknown entry step: " + entry);
        }
        Map<Exit, Set<String>> connections = parseConnections(graph.get("connections"), steps.keySet());
        return new PipelineDefinition(entry, steps, connections);
    }

    private static Map<String, Step> parseSteps(JsonObject definitions) {
        Set<String> availableActions = ActionFactory.getAvailableActions();
        Map<String, Step> steps = new HashMap<>();
        for (String key : definitions.keySet()) {
            if (key.isBlank()) {
                throw new IllegalArgumentException("Empty step key");
            }
            JsonObject definition = requireObject(definitions.get(key), key);
            String actionName = ActionFactory.canonicalName(requireString(definition, "action"));
            if (!availableActions.contains(actionName)) {
                throw new IllegalArgumentException("Unknown action at step " + key + ": " + actionName);
            }
            JsonValue params = definition.getOrDefault("params", JsonValue.EMPTY_JSON_OBJECT);
            steps.put(key, new Step(actionName, requireObject(params, key + ".params")));
        }
        return steps;
    }

    private static Map<Exit, Set<String>> parseConnections(JsonValue value, Set<String> stepKeys) {
        if (!(value instanceof JsonArray edges)) {
            throw new IllegalArgumentException("connections must be an array");
        }
        Map<Exit, Set<String>> connections = new HashMap<>();
        for (JsonValue edge : edges) {
            JsonObject connection = requireObject(edge, "connection");
            String from = requireString(connection, "from");
            String to = requireString(connection, "to");
            String outcome = requireString(connection, "on");
            if (!stepKeys.contains(from) || !stepKeys.contains(to)) {
                throw new IllegalArgumentException("Unknown step in connection " + from + " -> " + to);
            }
            if (!"success".equals(outcome) && !"error".equals(outcome)) {
                throw new IllegalArgumentException("Expected success or error in connection from " + from);
            }
            Exit exit = new Exit(from, outcome);
            Set<String> targets = connections.computeIfAbsent(exit, ignored -> new LinkedHashSet<>());
            if (!targets.add(to)) {
                throw new IllegalArgumentException("Duplicate " + outcome + " connection " + from + " -> " + to);
            }
        }
        return connections;
    }

    public boolean usesPython() {
        return steps.values().stream().anyMatch(step -> PythonAction.NAME.equals(step.actionName()));
    }

    Step step(String key) {
        return steps.get(key);
    }

    Set<String> successors(String key, boolean failed) {
        Exit exit = new Exit(key, failed ? "error" : "success");
        return Collections.unmodifiableSet(connections.getOrDefault(exit, Set.of()));
    }

    private static JsonObject requireObject(JsonValue value, String field) {
        if (value instanceof JsonObject json) {
            return json;
        }
        throw new IllegalArgumentException(field + " must be an object");
    }

    private static String requireString(JsonObject object, String field) {
        if (object.get(field) instanceof JsonString text && !text.getString().isBlank()) {
            return text.getString();
        }
        throw new IllegalArgumentException("Expected a non-empty string for " + field);
    }
}
