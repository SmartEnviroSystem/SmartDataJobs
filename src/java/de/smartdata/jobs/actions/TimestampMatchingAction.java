package de.smartdata.jobs.actions;

import de.smartdata.jobs.data.SmartDataAccessor;
import de.smartdata.jobs.data.SmartDataAccessorException;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** Matches two SmartData tables by nearest timestamp, as in the SWAC preview. */
public class TimestampMatchingAction extends Action {
    public static final String NAME = "TimestampMatchingAction";
    private static final int MAX_ROWS = 10000;
    private static final long MICROS_PER_SECOND = 1000000;
    private static final long MAX_SAFE_INTEGER = 9007199254740991L;
    private static final Pattern TIMESTAMP = Pattern.compile(
            "^(\\d{4}-\\d{2}-\\d{2})[T ](\\d{2}:\\d{2}:\\d{2})(\\.\\d{1,6})?(Z|[+-]\\d{2}:?\\d{2})?$");

    private String smartdataurl;
    private String storage;
    private String sourceA;
    private String sourceB;
    private String timestampA;
    private String timestampB;
    private boolean union;
    private long toleranceMicros;

    @Override
    public JsonArray getParamsDescription() {
        return Json.createArrayBuilder()
                .add(param("smartdataurl", "url", "Base URL of the SmartData instance. Defaults to /SmartData.", true))
                .add(param("storage", "string", "Storage containing both tables. Defaults to smartmonitoring.", true))
                .add(param("source_a", "string", "Name of the first source table.", false))
                .add(param("source_b", "string", "Name of the second source table.", false))
                .add(param("timestamp_column_a", "string", "Timestamp column in the first table.", false))
                .add(param("timestamp_column_b", "string", "Timestamp column in the second table.", false))
                .add(param("matching_mode", "string", "intersection or union.", false))
                .add(param("tolerance_seconds", "int", "Inclusive tolerance in whole seconds (0 to 86400).", false))
                .build();
    }

    private static JsonObjectBuilder param(String name, String type, String description, boolean optional) {
        return Json.createObjectBuilder().add("name", name).add("type", type)
                .add("description", description).add("optional", optional);
    }

    @Override
    public void setParams(JsonObject params) throws ActionConfigurationException {
        try {
            smartdataurl = params.getString("smartdataurl", "/SmartData");
            if (smartdataurl.startsWith("/") && !smartdataurl.startsWith("//")) {
                smartdataurl = "http://localhost:8080" + smartdataurl;
            }
            URI url = URI.create(smartdataurl);
            if (!("http".equalsIgnoreCase(url.getScheme()) || "https".equalsIgnoreCase(url.getScheme()))
                    || url.getHost() == null || url.getUserInfo() != null || url.getQuery() != null || url.getFragment() != null) {
                throw new ActionConfigurationException("Ungültige SmartData-Basis-URL.");
            }
            smartdataurl = smartdataurl.replaceFirst("/+$", "");
            storage = identifier(params.getString("storage", "smartmonitoring"), "storage");
            sourceA = identifier(params.getString("source_a", null), "source_a");
            sourceB = identifier(params.getString("source_b", null), "source_b");
            timestampA = identifier(params.getString("timestamp_column_a", null), "timestamp_column_a");
            timestampB = identifier(params.getString("timestamp_column_b", null), "timestamp_column_b");
            if (sourceA.equals(sourceB)) {
                throw new ActionConfigurationException("Bitte zwei unterschiedliche Quelltabellen auswählen.");
            }
            String mode = params.getString("matching_mode", "");
            if (!"intersection".equals(mode) && !"union".equals(mode)) {
                throw new ActionConfigurationException("Matching-Modus muss intersection oder union sein.");
            }
            union = "union".equals(mode);
            if (!(params.get("tolerance_seconds") instanceof JsonNumber tolerance)
                    || !tolerance.isIntegral() || tolerance.longValueExact() < 0 || tolerance.longValueExact() > 86400) {
                throw new ActionConfigurationException("Die Toleranz muss zwischen 0 und 86400 ganzen Sekunden liegen.");
            }
            toleranceMicros = tolerance.longValueExact() * MICROS_PER_SECOND;
        } catch (ClassCastException | IllegalArgumentException | ArithmeticException ex) {
            throw new ActionConfigurationException("Ungültige Parameter für das Zeitstempel-Matching.");
        }
    }

    private static String identifier(String name, String parameter) throws ActionConfigurationException {
        if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")) {
            throw new ActionConfigurationException("Ungültiger oder fehlender Bezeichner in " + parameter + ".");
        }
        return name;
    }

    @Override
    public JsonObject call() {
        if (inPipeline()) {
            getRun().getChainRun().registerSource(storage, sourceA);
            getRun().getChainRun().registerSource(storage, sourceB);
        }
        try {
            SmartDataAccessor accessor = new SmartDataAccessor(smartdataurl);
            boolean zonedA = hasTimeZone(accessor, sourceA, timestampA);
            boolean zonedB = hasTimeZone(accessor, sourceB, timestampB);
            if (zonedA != zonedB) {
                throw new SmartDataAccessorException("Zeitspalten mit und ohne Zeitzone können nicht gemischt werden.");
            }
            List<Row> a = loadRows(accessor, sourceA, timestampA);
            List<Row> b = loadRows(accessor, sourceB, timestampB);
            JsonArray records = match(a, b);
            return Json.createObjectBuilder().add("state", "finished").add("records", records)
                    .add("rowCount", records.size()).build();
        } catch (SmartDataAccessorException | IllegalArgumentException ex) {
            return Json.createObjectBuilder().add("state", "failed").add("statemsg", ex.getMessage()).build();
        }
    }

    private boolean hasTimeZone(SmartDataAccessor accessor, String table, String column)
            throws SmartDataAccessorException {
        String type = accessor.matchingTimestampType(storage, table, column).toLowerCase(Locale.ROOT);
        if (!type.contains("timestamp") && !type.contains("datetime")) {
            throw new SmartDataAccessorException("Quelle „" + table + "“ benötigt eine Timestamp-Spalte „" + column + "“.");
        }
        return type.contains("timestamptz") || type.contains("with time zone");
    }

    private List<Row> loadRows(SmartDataAccessor accessor, String table, String column)
            throws SmartDataAccessorException {
        JsonArray records = accessor.fetchMatchingSource(storage, table, MAX_ROWS + 1);
        if (records.size() > MAX_ROWS) {
            throw new SmartDataAccessorException("Quelle „" + table + "“ enthält mehr als " + MAX_ROWS + " Datensätze.");
        }
        List<Row> rows = new ArrayList<>(records.size());
        for (JsonValue value : records) {
            if (!(value instanceof JsonObject row)) {
                throw new SmartDataAccessorException("Ungültiger Datensatz in Quelle „" + table + "“.");
            }
            try {
                rows.add(new Row(row, rows.size(), timeKey(row.get(column))));
            } catch (IllegalArgumentException ex) {
                throw new SmartDataAccessorException("Ungültiger Zeitstempel in „" + table + "." + column
                        + "“, Zeile " + (rows.size() + 1) + ".");
            }
        }
        return rows;
    }

    private static Long timeKey(JsonValue value) {
        if (value == null || value == JsonValue.NULL) {
            return null;
        }
        if (!(value instanceof JsonString text)) {
            throw new IllegalArgumentException("Expected timestamp text.");
        }
        var match = TIMESTAMP.matcher(text.getString());
        if (!match.matches()) {
            throw new IllegalArgumentException("Invalid timestamp format.");
        }
        String fraction = match.group(3);
        String zone = match.group(4);
        try {
            LocalDateTime local = LocalDateTime.parse(match.group(1) + "T" + match.group(2)
                    + (fraction == null ? "" : fraction));
            Instant instant = local.toInstant(zone == null ? ZoneOffset.UTC : ZoneOffset.of(zone));
            long micros = instant.getEpochSecond() * MICROS_PER_SECOND + instant.getNano() / 1000;
            if (micros < -MAX_SAFE_INTEGER || micros > MAX_SAFE_INTEGER) {
                throw new IllegalArgumentException("Timestamp outside supported range.");
            }
            return micros;
        } catch (DateTimeException ex) {
            throw new IllegalArgumentException("Invalid timestamp.", ex);
        }
    }

    private JsonArray match(List<Row> a, List<Row> b) {
        Set<String> columnsA = columns(a, "a_");
        Set<String> columnsB = columns(b, "b_");
        List<Row> sorted = b.stream().filter(row -> row.time() != null)
                .sorted(Comparator.comparingLong(Row::time)).toList();
        List<Row> nearestCandidates = new ArrayList<>();
        for (Row row : sorted) {
            int last = nearestCandidates.size() - 1;
            if (last < 0 || !nearestCandidates.get(last).time().equals(row.time())) {
                nearestCandidates.add(row);
            } else if (byId(row, nearestCandidates.get(last)) < 0) {
                nearestCandidates.set(last, row);
            }
        }

        boolean[] used = new boolean[b.size()];
        JsonArrayBuilder records = Json.createArrayBuilder();
        for (Row row : a) {
            Row partner = nearest(row, nearestCandidates);
            if (partner != null) {
                used[partner.index()] = true;
            }
            if (partner != null || union) {
                records.add(flatten(row, partner, columnsA, columnsB));
            }
        }
        if (union) {
            for (Row row : b) {
                if (!used[row.index()]) {
                    records.add(flatten(null, row, columnsA, columnsB));
                }
            }
        }
        return records.build();
    }

    private Row nearest(Row row, List<Row> candidates) {
        if (row.time() == null) {
            return null;
        }
        int lo = 0;
        int hi = candidates.size();
        while (lo < hi) {
            int mid = (lo + hi) / 2;
            if (candidates.get(mid).time() < row.time()) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }

        Row best = null;
        long bestDistance = Long.MAX_VALUE;
        for (int i = Math.max(0, lo - 1); i <= lo && i < candidates.size(); i++) {
            Row candidate = candidates.get(i);
            long distance = Math.abs(candidate.time() - row.time());
            if (distance <= toleranceMicros && (distance < bestDistance
                    || (distance == bestDistance && byId(candidate, best) < 0))) {
                best = candidate;
                bestDistance = distance;
            }
        }
        return best;
    }

    private static int byId(Row a, Row b) {
        Long x = numericId(a.data().get("id"));
        Long y = numericId(b.data().get("id"));
        if (x != null && y != null && !x.equals(y)) {
            return Long.compare(x, y);
        }
        return Integer.compare(a.index(), b.index());
    }

    private static Long numericId(JsonValue value) {
        if (value instanceof JsonNumber number) {
            BigDecimal id = number.bigDecimalValue().stripTrailingZeros();
            if (id.scale() <= 0 && id.abs().compareTo(BigDecimal.valueOf(MAX_SAFE_INTEGER)) <= 0) {
                return id.longValueExact();
            }
        }
        return null;
    }

    private static Set<String> columns(List<Row> rows, String prefix) {
        Set<String> columns = new LinkedHashSet<>();
        for (Row row : rows) {
            columns.addAll(row.data().keySet());
        }
        for (String column : columns) {
            if ((prefix + column).getBytes(StandardCharsets.UTF_8).length > 63) {
                throw new IllegalArgumentException("Ergebnisspalte „" + prefix + column
                        + "“ überschreitet das PostgreSQL-Limit von 63 Bytes.");
            }
        }
        return columns;
    }

    private static JsonObjectBuilder flatten(Row a, Row b, Set<String> columnsA, Set<String> columnsB) {
        JsonObjectBuilder result = Json.createObjectBuilder();
        columnsA.forEach(column -> result.add("a_" + column, value(a, column)));
        columnsB.forEach(column -> result.add("b_" + column, value(b, column)));
        if (a == null || b == null) {
            result.addNull("difference_seconds");
        } else {
            result.add("difference_seconds", BigDecimal.valueOf(Math.abs(a.time() - b.time()), 6));
        }
        return result;
    }

    private static JsonValue value(Row row, String column) {
        return row == null ? JsonValue.NULL : row.data().getOrDefault(column, JsonValue.NULL);
    }

    private record Row(JsonObject data, int index, Long time) {}
}
