package de.smartdata.jobs.actions;

import de.smartdata.jobs.data.ChainRun;
import de.smartdata.jobs.data.RunRecord;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonValue;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * Abstract class for actions that can be executed timed and repeated
 *
 * @author Florian Fehring
 */
public abstract class Action implements Callable<JsonObject> {

    private Long id;
    private JsonObject preJobsInfo;
    private RunRecord run;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public JsonObject getPreJobsInfo() {
        return preJobsInfo;
    }

    public void setPreJobsInfo(JsonObject preJobsInfo) {
        this.preJobsInfo = preJobsInfo;
    }

    /** The current run; getRun().getChainRun() gives the chain run it belongs to. */
    protected RunRecord getRun() {
        return run;
    }

    public void setRun(RunRecord run) {
        this.run = run;
    }

    protected boolean isRelativePaths() {
        return run != null && run.isRelativePaths();
    }

    protected boolean isIsolatedTables() {
        return run != null && run.isIsolatedTables();
    }

    protected Path getStagingDir() {
        return run != null ? run.getStagingDir() : null;
    }

    /** Resolves a base collection to its run-isolated name when isolatedtables=true. */
    protected String resolveIsolatedCollection(String baseCollection) {
        if (isIsolatedTables() && run != null && baseCollection != null) {
            return ChainRun.isolatedCollection(baseCollection, run.getChainrunid());
        }
        return baseCollection;
    }

    /** Returns the predecessor job's isolated collection name, if it produced one. */
    protected String preJobIsolatedCollection() {
        JsonValue preResult = extractPreJobResult();
        if (preResult instanceof JsonObject obj) {
            String iso = obj.getString("isolatedCollection", null);
            if (iso != null && !iso.isBlank()) {
                return iso;
            }
        }
        return null;
    }

    /** Returns the predecessor job's storage name, if it produced one. */
    protected String preJobStorage() {
        JsonValue preResult = extractPreJobResult();
        if (preResult instanceof JsonObject obj) {
            String st = obj.getString("storage", null);
            if (st != null && !st.isBlank()) {
                return st;
            }
        }
        return null;
    }

    /**
     * Resolves a relative path inside the current run's staging directory.
     * Rejects absolute paths and path traversal outside the staging directory.
     */
    protected Path resolveStagedPath(String rawPath) throws IOException {
        Path stagingDir = getStagingDir();
        if (stagingDir == null) {
            throw new IOException("Job has relativepaths=true, but no staging directory is available.");
        }
        if (rawPath == null || rawPath.isBlank()) {
            throw new IOException("Relative path is empty.");
        }
        Path candidate = Path.of(rawPath);
        if (candidate.isAbsolute() || rawPath.startsWith("/") || rawPath.startsWith("\\")) {
            throw new IOException("Job has relativepaths=true, absolute path is not allowed: " + rawPath);
        }
        Path base = stagingDir.toAbsolutePath().normalize();
        Path resolved = base.resolve(candidate).normalize();
        if (!resolved.startsWith(base)) {
            throw new IOException("Job has relativepaths=true, path escapes staging directory: " + rawPath);
        }
        return resolved;
    }

    /**
     * Creates a description of params. Must follow the Common Configuration
     * Model (CCM). At least name, type, desciprtion and optional Attribute must
     * exist for every posible param.
     *
     * @return JsonArray with description of possible params.
     */
    public abstract JsonArray getParamsDescription();

    /**
     * Set action params. Params are individual for each action.
     *
     * @param params Actions parameters
     * @throws ActionConfigurationException
     */
    public abstract void setParams(JsonObject params) throws ActionConfigurationException;

    /**
     * Side effects of a job with these params, derived from the params whose
     * description carries an "effect" (read, write, delete, mark, file, exec, send).
     * A collection param takes its storage from the param named by "storageparam", default storage.
     * category is read, reversible (isolated or undone when the job fails) or irreversible.
     */
    public JsonArray getEffects(JsonObject params) {
        return getEffects(params, null);
    }

    /**
     * Side effects of a job taking its isolation flags (isolatedtables, relativepaths) into account.
     */
    public JsonArray getEffects(JsonObject params, JsonObject job) {
        JsonArrayBuilder effects = Json.createArrayBuilder();
        if (params == null) {
            return effects.build();
        }
        boolean isolatedTables = job != null && job.getBoolean("isolatedtables", false);
        boolean relativePaths = job != null && job.getBoolean("relativepaths", false);
        for (JsonObject param : getParamsDescription().getValuesAs(JsonObject.class)) {
            String kind = param.getString("effect", null);
            String name = param.getString("name");
            if (kind == null || !params.containsKey(name)) {
                continue;
            }
            String type = param.getString("type", null);
            String category;
            boolean isolated = false;
            boolean breaking = false;
            if ("read".equals(kind)) {
                category = "read";
            } else if ("collection".equals(type) && ("write".equals(kind) || "delete".equals(kind))) {
                isolated = isolatedTables;
                category = isolated ? "reversible" : "irreversible";
                breaking = !isolated;
            } else if ("file".equals(kind) || "exec".equals(kind)) {
                isolated = relativePaths;
                category = isolated ? "reversible" : "irreversible";
                breaking = !isolated;
            } else {
                category = "irreversible";
                breaking = true;
            }
            JsonObjectBuilder effect = Json.createObjectBuilder()
                    .add("kind", kind)
                    .add("category", category)
                    .add("breaking", breaking)
                    .add("param", name);
            if (!"read".equals(kind)) {
                effect.add("isolated", isolated);
            }
            if ("collection".equals(type)) {
                effect.add("smartdataurl", params.getOrDefault("smartdataurl", JsonValue.NULL))
                        .add("storage", params.getOrDefault(param.getString("storageparam", "storage"), Json.createValue("public")))
                        .add("collection", params.get(name));
            } else {
                effect.add("value", params.get(name));
            }
            effects.add(effect);
        }
        return effects.build();
    }

    /**
     * Executes the action and returns the result.
     *
     * @return Action execution result
     */
    @Override
    public abstract JsonObject call();

    /**
     * Extracts the result from the previous executed job.
     *
     * @return JsonValue containing the results of the previous job
     */
    protected JsonValue extractPreJobResult() {
        JsonObject preJobInfo = getPreJobsInfo();
        if (preJobInfo != null && preJobInfo.containsKey("result")) {
            return preJobInfo.get("result");
        }
        return null;
    }

    /**
     * Gets the effective payload for a request body combined from the result of
     * a previous job and a given request body JsonObject.
     *
     * @param preJobField Field in the previous result to get data from
     * @param requestBody Content for request body if no previous data could be
     * found
     * @return
     */
    protected JsonValue getEffectivePayload(String preJobField, JsonValue requestBody) {
        JsonValue preJobResult = this.extractPreJobResult();
        JsonValue extracted = null;

        if (preJobResult != null && preJobResult.getValueType() == JsonValue.ValueType.OBJECT) {
            JsonObject resultObj = preJobResult.asJsonObject();
            if (preJobField != null && resultObj.containsKey(preJobField)) {
                extracted = resultObj.get(preJobField);
            } else if (preJobField == null) {
                extracted = resultObj;
            }
        } else if (preJobResult != null && preJobField == null) {
            extracted = preJobResult;
        }

        if (requestBody != null) {
            if (extracted != null) {
                if (extracted.getValueType() == JsonValue.ValueType.OBJECT
                        && requestBody.getValueType() == JsonValue.ValueType.OBJECT) {
                    return mergeJsonObjects(extracted.asJsonObject(), requestBody.asJsonObject());

                } else if (extracted.getValueType() == JsonValue.ValueType.ARRAY
                        && requestBody.getValueType() == JsonValue.ValueType.ARRAY) {
                    return mergeJsonArrays(extracted.asJsonArray(), requestBody.asJsonArray());
                } else {
                    // If there is no way to merge extracted has priority
                    return extracted;
                }
            } else {
                // If no extracted result is available use configured default body
                return requestBody;
            }
        } else if (extracted != null) {
            return extracted;
        }

        throw new IllegalStateException("No body provided and no usable result from previous job.");
    }

    /**
     * Merges two JsonObjects
     *
     * @param base
     * @param override
     * @return
     */
    private JsonObject mergeJsonObjects(JsonObject base, JsonObject override) {
        JsonObjectBuilder merged = Json.createObjectBuilder();
        for (Map.Entry<String, JsonValue> entry : base.entrySet()) {
            merged.add(entry.getKey(), entry.getValue());
        }
        for (Map.Entry<String, JsonValue> entry : override.entrySet()) {
            merged.add(entry.getKey(), entry.getValue()); // override hat Vorrang
        }
        return merged.build();
    }

    private JsonArray mergeJsonArrays(JsonArray base, JsonArray extra) {
        JsonArrayBuilder builder = Json.createArrayBuilder();
        base.forEach(builder::add);
        extra.forEach(builder::add);
        return builder.build();
    }

}
