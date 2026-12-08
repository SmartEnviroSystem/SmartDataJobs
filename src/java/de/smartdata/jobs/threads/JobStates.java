package de.smartdata.jobs.threads;

import de.smartdata.jobs.data.RunRecord;
import de.smartdata.jobs.data.SmartDataAccessor;
import de.smartdata.jobs.data.SmartDataAccessorException;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonValue;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/** One request's copy of the runner state. No mutable schedules escape the runner lock. */
final class JobStates {
    private final Map<Long, String> standalone = new HashMap<>();
    private final Map<Long, Pipeline> pipelines = new TreeMap<>();

    private static final class Pipeline {
        UUID current;
        final List<UUID> waiting = new ArrayList<>();
        final Map<String, JsonObject> steps = new LinkedHashMap<>();
    }

    private Pipeline pipeline(long id) {
        return pipelines.computeIfAbsent(id, ignored -> new Pipeline());
    }

    void active(long id, UUID run) {
        pipeline(id).current = run;
    }

    void waiting(long id, UUID run) {
        pipeline(id).waiting.add(run);
    }

    void scheduled(RunRecord run, boolean running) {
        String state = running ? "running" : "waiting";
        if (run.getChainid() == null) {
            // A timer may be waiting while a single execution of the same job runs.
            if (running || !standalone.containsKey(run.getJobid())) {
                standalone.put(run.getJobid(), state);
            }
            return;
        }
        Pipeline pipeline = pipelines.get(run.getChainid());
        if (pipeline != null && run.getChainrunid().equals(pipeline.current)) {
            String id = run.getRunid().toString();
            pipeline.steps.put(id, step(run.getJobid(), id, run.getStep(), state, JsonValue.EMPTY_JSON_ARRAY));
        }
    }

    JsonObject toJson(SmartDataAccessor data, String storage, String collection) throws SmartDataAccessorException {
        Set<Long> pipelineJobs = new HashSet<>();
        for (JsonObject row : records(data, storage, collection + "_pipelines", "id,startjob_id")) {
            pipeline(row.getJsonNumber("id").longValue());
            pipelineJobs.add(row.getJsonNumber("startjob_id").longValue());
        }
        for (JsonObject edge : records(data, storage, collection + "_edges", "chainid,pre_job_id,post_job_id")) {
            if (edge.get("chainid") instanceof JsonNumber) {
                pipelineJobs.add(edge.getJsonNumber("pre_job_id").longValue());
                pipelineJobs.add(edge.getJsonNumber("post_job_id").longValue());
            }
        }
        List<JsonObject> jobs = records(data, storage, collection, "id");
        JsonObjectBuilder result = Json.createObjectBuilder();
        Map<Long, JsonObject> logs;
        String emptyState = "never_started";
        try {
            logs = data.latestStandaloneLogs(storage, collection, jobs);
        } catch (SmartDataAccessorException ex) {
            logs = Map.of();
            emptyState = "unknown";
            result.add("logError", ex.getLocalizedMessage());
        }
        JsonArrayBuilder jobStates = Json.createArrayBuilder();
        for (JsonObject job : jobs) {
            long id = job.getJsonNumber("id").longValue();
            JsonObject log = logs.get(id);
            if (pipelineJobs.contains(id) && log == null && !standalone.containsKey(id)) {
                continue;
            }
            String state = standalone.getOrDefault(id, log == null ? emptyState : log.getString("runstate", "unknown"));
            jobStates.add(Json.createObjectBuilder().add("id", id).add("state", state)
                    .add("lastlog", log == null ? JsonValue.EMPTY_JSON_ARRAY : Json.createArrayBuilder().add(log).build()));
        }

        JsonArrayBuilder pipelineStates = Json.createArrayBuilder();
        for (var entry : pipelines.entrySet()) {
            Pipeline pipeline = entry.getValue();
            JsonArrayBuilder waiting = Json.createArrayBuilder();
            for (UUID run : pipeline.waiting) {
                waiting.add(Json.createObjectBuilder().add("chainrunid", run.toString()));
            }
            JsonObjectBuilder item = Json.createObjectBuilder().add("chainid", entry.getKey().longValue())
                    .add("waitingRuns", waiting);
            if (pipeline.current == null) {
                item.addNull("currentRun").add("state", pipeline.waiting.isEmpty() ? "idle" : "waiting");
            } else {
                item.add("currentRun", currentRun(data, storage, collection, pipeline)).add("state", "running");
            }
            pipelineStates.add(item);
        }
        return result.add("jobs", jobStates).add("pipelines", pipelineStates).build();
    }

    private static List<JsonObject> records(SmartDataAccessor data, String storage, String collection, String fields)
            throws SmartDataAccessorException {
        return data.fetchData(storage, collection, fields, null, null, null, null, null, null,
                Json.createObjectBuilder()).getValuesAs(JsonObject.class);
    }

    private static JsonObject currentRun(SmartDataAccessor data, String storage, String collection, Pipeline pipeline) {
        JsonObjectBuilder result = Json.createObjectBuilder().add("chainrunid", pipeline.current.toString());
        try {
            for (JsonObject log : data.fetchRunsOfChain(storage, collection, pipeline.current).getValuesAs(JsonObject.class)) {
                String id = log.getString("runid");
                pipeline.steps.put(id, step(log.getJsonNumber("datajob_id").longValue(), id, log.getInt("step"),
                        log.getString("runstate", "unknown"), Json.createArrayBuilder().add(log).build()));
            }
        } catch (SmartDataAccessorException ex) {
            // Live steps are still useful while their log cannot be read.
            result.add("error", ex.getLocalizedMessage());
        }
        JsonArrayBuilder steps = Json.createArrayBuilder();
        pipeline.steps.values().stream().sorted(Comparator.comparingInt((JsonObject s) -> s.getInt("step"))
                .thenComparing(s -> s.getString("runid"))).forEach(steps::add);
        return result.add("steps", steps).build();
    }

    private static JsonObject step(long jobid, String runid, int depth, String state, JsonArray lastlog) {
        return Json.createObjectBuilder().add("id", jobid).add("runid", runid).add("step", depth)
                .add("state", state).add("lastlog", lastlog).build();
    }
}
