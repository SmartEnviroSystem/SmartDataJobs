package de.smartdata.jobs.data;

import de.smartdata.jobs.actions.ActionConfigurationException;
import java.sql.Connection;
import java.sql.SQLException;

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

/** Convert saved action configurations in place. Does not perform any aggregation. */
public final class ConsolidationMigration {
    private static final String DEFAULT_LYSER = "/SmartDataLyser";
    private static final String API = "/smartdatalyser/aggregation/";
    private static final Set<String> MATCH = Set.of("TimestampMatchingAction", "TimestampMatching");
    private static final Set<String> WINDOWS = Set.of("TemporalConsolidation", "TemporalConsolidationAction");

    private ConsolidationMigration() {}

    public static boolean required(JsonObject job) {
        String action = job.getString("action", "");
        return MATCH.contains(action) || WINDOWS.contains(action);
    }

    public static JsonObject migrate(SmartDataAccessor accessor, String storage, String collection, JsonObject job)
            throws SmartDataAccessorException {
        long id = job.getJsonNumber("id").longValueExact();
        String table = SmartDataAccessor.qualifiedTable(storage, collection);
        String params = SmartDataAccessor.qualifiedTable(storage, collection + "_params");
        JobTransaction tx = JobTransaction.begin();
        try (Connection db = accessor.getConnection()) {
            if (db == null || db.getAutoCommit()) throw new SQLException("Lokale Jobtransaktion fehlt.");
            String action;
            try (var lock = db.prepareStatement("SELECT action FROM " + table + " WHERE id=? FOR UPDATE")) {
                lock.setLong(1, id);
                try (var rows = lock.executeQuery()) {
                    if (!rows.next()) throw new SQLException("Job fehlt.");
                    action = rows.getString(1);
                }
            }
            if (!"ReadData".equals(action)) {
                if (!job.getString("action").equals(action)) throw new SQLException("Job wurde inzwischen geändert.");
                JsonObjectBuilder old = Json.createObjectBuilder();
                Set<String> keys = new HashSet<>();
                boolean matching = MATCH.contains(action);
                Set<String> allowed = matching
                        ? Set.of("smartdataurl","storage","source_a","source_b","timestamp_column_a","timestamp_column_b",
                                "matching_mode","tolerance_seconds")
                        : Set.of("lyserurl","sources","mapping","dateattribute","windowseconds","start","end");
                try (var read = db.prepareStatement("SELECT key,value FROM " + params + " WHERE datajob_id=? FOR UPDATE")) {
                    read.setLong(1, id);
                    try (var rows = read.executeQuery()) {
                        while (rows.next()) {
                            String key = rows.getString(1);
                            String value = rows.getString(2);
                            if (!allowed.contains(key) || !keys.add(key)) throw new SQLException("Unbekannter oder doppelter Parameter " + key);
                            if ("windowseconds".equals(key) || "tolerance_seconds".equals(key)) old.add(key, Integer.parseInt(value));
                            else old.add(key, value);
                        }
                    }
                }
                JsonObject settings = old.build();
                JsonObject body = matching ? matchingBody(settings) : windowBody(settings);
                String url = (settings.containsKey("lyserurl") ? serviceUrl(settings.getString("lyserurl")) : DEFAULT_LYSER) + API
                        + (matching ? "timestampmatching" : "temporalcluster");
                try (var remove = db.prepareStatement("DELETE FROM " + params + " WHERE datajob_id=?")) {
                    remove.setLong(1, id);
                    if (remove.executeUpdate() != keys.size()) throw new SQLException("Parameter wurden inzwischen geändert.");
                }
                try (var insert = db.prepareStatement("INSERT INTO " + params + " (datajob_id,key,type,value) VALUES (?,?,?,?)")) {
                    for (var entry : java.util.Map.of("url", url, "requestmethod", "POST", "body", body.toString()).entrySet()) {
                        insert.setLong(1, id);
                        insert.setString(2, entry.getKey());
                        insert.setString(3, "url".equals(entry.getKey()) ? "url" : "string");
                        insert.setString(4, entry.getValue());
                        if (insert.executeUpdate() != 1) throw new SQLException("Parameter konnte nicht gespeichert werden.");
                    }
                }
                try (var update = db.prepareStatement("UPDATE " + table + " SET action='ReadData' WHERE id=?")) {
                    update.setLong(1, id);
                    if (update.executeUpdate() != 1) throw new SQLException("Job konnte nicht aktualisiert werden.");
                }
            }
            String error = tx.end(true);
            if (error != null) throw new SQLException(error);
            return Json.createObjectBuilder(job).add("action", "ReadData").build();
        } catch (SQLException | ActionConfigurationException | RuntimeException ex) {
            throw new SmartDataAccessorException("Migration von Job " + id + " fehlgeschlagen: " + ex.getMessage());
        } finally {
            tx.end(false);
        }
    }

    private static JsonObject matchingBody(JsonObject params) throws ActionConfigurationException {
        String mode = params.getString("matching_mode", "");
        int tolerance = params.getInt("tolerance_seconds", -1);
        if (!Set.of("intersection", "union").contains(mode) || tolerance < 0 || tolerance > 86400
                || params.getString("source_a", "").equals(params.getString("source_b", ""))) {
            throw new ActionConfigurationException("Ungültige Matching-Konfiguration.");
        }
        String base = params.getString("smartdataurl", "/SmartData");
        if (!"/SmartData".equals(base)) base = serviceUrl(base);
        var sources = Json.createArrayBuilder();
        for (String side : new String[]{"a", "b"}) {
            sources.add(Json.createObjectBuilder()
                    .add("smartdataurl", base)
                    .add("storage", identifier(params.getString("storage", "smartmonitoring"), "storage"))
                    .add("collection", identifier(params.getString("source_" + side, null), "source_" + side))
                    .add("dateattribute", identifier(params.getString("timestamp_column_" + side, null), "timestamp_column_" + side)));
        }
        return Json.createObjectBuilder().add("datasources", sources).add("matching_mode", mode)
                .add("tolerance_seconds", tolerance).build();
    }

    private static JsonObject windowBody(JsonObject params) throws ActionConfigurationException {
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
            return request.build();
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
}
