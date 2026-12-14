package de.smartdata.jobs.actions;

import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonException;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.io.StringReader;
import java.net.URI;
import java.time.LocalDateTime;
import java.time.format.DateTimeParseException;
import java.util.HashSet;
import java.util.Set;

/** Consolidates two SmartData collections using the SmartDataLyser time-window API. */
public class TemporalConsolidationAction extends Action {
    public static final String NAME = "TemporalConsolidation";
    private static final String ENDPOINT = "/smartdatalyser/aggregation/temporalcluster";
    private static final String DEFAULT_LYSER = "http://localhost:8080/SmartDataLyser";
    private final ReadDataAction read = new ReadDataAction();

    @Override
    public JsonArray getParamsDescription() {
        return Json.createArrayBuilder()
                .add(param("lyserurl", "url", "Base URL of SmartDataLyser.", true))
                .add(param("sources", "string", "JSON array with two sources (smartdataurl, storage, collection, optional filter and limit).", false))
                .add(param("mapping", "string", "JSON object mapping source_attr to target_attr, optionally with source_pointer.", false))
                .add(param("dateattribute", "string", "Timestamp column in both sources. Default ts.", true))
                .add(param("windowseconds", "int", "UTC time window in seconds. Default 30.", true))
                .add(param("start", "string", "Start of the read interval as a local ISO date-time. Supply together with end.", true))
                .add(param("end", "string", "End of the read interval as a local ISO date-time. Supply together with start.", true))
                .build();
    }

    private static JsonObjectBuilder param(String name, String type, String description, boolean optional) {
        return Json.createObjectBuilder().add("name", name).add("type", type)
                .add("description", description).add("optional", optional);
    }

    @Override
    public void setParams(JsonObject params) throws ActionConfigurationException {
        try {
            String timeColumn = identifier(params.getString("dateattribute", "ts"), "dateattribute");
            int windowSeconds = params.getInt("windowseconds", 30);
            if (windowSeconds < 1 || windowSeconds > 86400) {
                throw new ActionConfigurationException("windowseconds must be between 1 and 86400.");
            }

            JsonObjectBuilder request = Json.createObjectBuilder()
                    .add("datasources", sources(readJson(params, "sources").asJsonArray(), timeColumn))
                    .add("mapping", mapping(readJson(params, "mapping").asJsonObject()))
                    .add("date_attr", timeColumn)
                    .add("cluster_seconds", windowSeconds)
                    .add("onlyclosedclusters", false);
            setDateRange(request, params);
            // The request is built explicitly so no source write-back option can be forwarded.
            read.setParams(Json.createObjectBuilder()
                    .add("url", serviceUrl(params.getString("lyserurl", DEFAULT_LYSER)) + ENDPOINT)
                    .add("requestmethod", "POST")
                    .add("body", request)
                    .build());
        } catch (ClassCastException | JsonException | IllegalArgumentException | ArithmeticException | DateTimeParseException ex) {
            throw new ActionConfigurationException("Invalid temporal consolidation parameters: " + ex.getMessage());
        }
    }

    private static JsonValue readJson(JsonObject params, String name) throws ActionConfigurationException {
        JsonValue value = params.get(name);
        if (value == null || value == JsonValue.NULL) {
            throw new ActionConfigurationException("Missing parameter " + name + ".");
        }
        if (value instanceof JsonString text) {
            try (var reader = Json.createReader(new StringReader(text.getString()))) {
                return reader.readValue();
            }
        }
        return value;
    }

    private static JsonArray sources(JsonArray items, String timeColumn) throws ActionConfigurationException {
        if (items.size() != 2) {
            throw new ActionConfigurationException("Configure exactly two sources.");
        }
        JsonArrayBuilder sources = Json.createArrayBuilder();
        for (JsonObject item : items.getValuesAs(JsonObject.class)) {
            long limit = 100;
            if (item.containsKey("limit")) {
                if (!(item.get("limit") instanceof JsonNumber number) || !number.isIntegral()) {
                    throw new ActionConfigurationException("Source limit must be a positive integer.");
                }
                limit = number.longValueExact();
                if (limit < 1) {
                    throw new ActionConfigurationException("Source limit must be a positive integer.");
                }
            }

            JsonObjectBuilder source = Json.createObjectBuilder()
                    .add("smartdataurl", serviceUrl(item.getString("smartdataurl", null)))
                    .add("storage", identifier(item.getString("storage", "public"), "storage"))
                    .add("collection", identifier(item.getString("collection", null), "collection"))
                    .add("dateattribute", timeColumn)
                    .add("order", timeColumn + " ASC")
                    .add("limit", limit);
            if (item.containsKey("filter")) {
                JsonArray filter = item.getJsonArray("filter");
                if (filter == null || !filter.stream().allMatch(JsonString.class::isInstance)) {
                    throw new ActionConfigurationException("Source filter must be a JSON array of strings.");
                }
                source.add("filter", filter);
            }
            sources.add(source);
        }
        return sources.build();
    }

    private static JsonObject mapping(JsonObject fields) throws ActionConfigurationException {
        if (fields.isEmpty()) {
            throw new ActionConfigurationException("Configure at least one mapping entry.");
        }
        JsonObjectBuilder mapping = Json.createObjectBuilder();
        Set<String> targets = new HashSet<>();
        for (var entry : fields.entrySet()) {
            JsonObject field = entry.getValue().asJsonObject();
            String from = identifier(field.getString("source_attr", null), "source_attr");
            String to = identifier(field.getString("target_attr", null), "target_attr");
            if ("ts".equals(to) || !targets.add(to)) {
                throw new ActionConfigurationException("Target attributes must be unique and cannot replace ts.");
            }
            JsonObjectBuilder item = Json.createObjectBuilder().add("source_attr", from).add("target_attr", to);
            String pointer = field.getString("source_pointer", null);
            if (pointer != null) {
                Json.createPointer(pointer);
                item.add("source_pointer", pointer);
            }
            mapping.add(entry.getKey(), item);
        }
        return mapping.build();
    }

    private static void setDateRange(JsonObjectBuilder request, JsonObject params) throws ActionConfigurationException {
        String start = params.getString("start", null);
        String end = params.getString("end", null);
        if (start == null && end == null) {
            return;
        }
        if (start == null || end == null || !LocalDateTime.parse(start).isBefore(LocalDateTime.parse(end))) {
            throw new ActionConfigurationException("Supply both start and end, with start before end.");
        }
        request.add("start", start).add("end", end);
    }

    private static String identifier(String value, String param) throws ActionConfigurationException {
        if (value == null || !value.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")) {
            throw new ActionConfigurationException("Invalid or missing " + param + ".");
        }
        return value;
    }

    private static String serviceUrl(String value) throws ActionConfigurationException {
        if (value == null || value.isBlank()) {
            throw new ActionConfigurationException("Missing service URL.");
        }
        if (value.startsWith("/") && !value.startsWith("//")) {
            value = "http://localhost:8080" + value;
        }
        URI url = URI.create(value);
        if (!("http".equalsIgnoreCase(url.getScheme()) || "https".equalsIgnoreCase(url.getScheme()))
                || url.getHost() == null || url.getUserInfo() != null || url.getQuery() != null || url.getFragment() != null) {
            throw new ActionConfigurationException("Expected a SmartData service base URL.");
        }
        return value.replaceFirst("/+$", "");
    }

    @Override
    public JsonObject call() {
        read.setRun(getRun());
        JsonObject result = read.call();
        if (!"finished".equals(result.getString("state", ""))) {
            return result;
        }
        if (result.get("records") instanceof JsonArray records) {
            return Json.createObjectBuilder(result).add("recordCount", records.size()).build();
        }
        return Json.createObjectBuilder(result).add("state", "failed")
                .add("statemsg", "SmartDataLyser did not return a records array.").build();
    }
}
