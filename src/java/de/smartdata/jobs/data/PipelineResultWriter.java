package de.smartdata.jobs.data;

import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonValue;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.StringJoiner;
import java.util.UUID;

/** Writes flat or SWAC-compatible PostgreSQL results in the current JobTransaction. */
final class PipelineResultWriter {
    private PipelineResultWriter() {}

    static void write(Connection connection, String storage, String collection, JsonArray rows)
            throws SQLException, SmartDataAccessorException {
        Map<String, String> types = new LinkedHashMap<>();
        for (JsonValue row : rows) {
            if (!(row instanceof JsonObject record)) {
                throw new SmartDataAccessorException("Each pipeline result row must be a JSON object.");
            }
            record.forEach((key, value) -> {
                String type = switch (value.getValueType()) {
                    case NUMBER -> "numeric";
                    case STRING -> "text";
                    case TRUE, FALSE -> "boolean";
                    case NULL -> "";
                    default -> "jsonb";
                };
                types.merge(key, type, PipelineResultWriter::mergeTypes);
            });
        }

        String table = identifier(storage) + "." + identifier(collection);
        StringJoiner definitions = new StringJoiner(", ");
        StringJoiner columns = new StringJoiner(", ");
        // Preserve source IDs, including duplicates, as ordinary result values.
        String identity = "id";
        while (types.containsKey(identity)) {
            identity = "_" + identity;
        }
        definitions.add(identifier(identity) + " bigserial PRIMARY KEY");
        for (var field : types.entrySet()) {
            String name = identifier(field.getKey());
            columns.add(name);
            definitions.add(name + " " + (field.getValue().isEmpty() ? "jsonb" : field.getValue()));
        }
        // A collision must fail, never append to an earlier run or replace its table.
        try (var create = connection.createStatement()) {
            create.executeUpdate("CREATE TABLE " + table + " (" + definitions + ")");
        }
        if (rows.isEmpty()) {
            return;
        }
        if (types.isEmpty()) {
            try (var insert = connection.prepareStatement("INSERT INTO " + table + " DEFAULT VALUES")) {
                for (int i = 0; i < rows.size(); i++) {
                    insert.addBatch();
                }
                insert.executeBatch();
            }
            return;
        }
        String sql = "INSERT INTO " + table + " (" + columns + ") SELECT " + columns
                + " FROM jsonb_populate_recordset(NULL::" + table + ", CAST(? AS jsonb))";
        try (PreparedStatement insert = connection.prepareStatement(sql)) {
            insert.setString(1, rows.toString());
            insert.executeUpdate();
        }
    }

    /** Same export columns as PipelineResultExport.js. Never replace a table. */
    static void writeSwac(Connection connection, String collection, JsonArray rows, boolean create,
            UUID batch, RunRecord.MatchingSources sources, String rule) throws SQLException, SmartDataAccessorException {
        if (collection == null || !collection.matches("[A-Za-z_][A-Za-z0-9_]{0,62}")
                || (create && (!collection.matches("[a-z][a-z0-9_]{0,62}") || collection.startsWith("pg_")))) {
            throw new SmartDataAccessorException("Ungültiger Name für die SWAC-Ergebnistabelle.");
        }
        if (rows.size() > 20000) {
            throw new SmartDataAccessorException("Der SWAC-Export erlaubt höchstens 20.000 Zeilen.");
        }
        String table = "smartmonitoring." + identifier(collection);
        if (create) {
            try (var statement = connection.createStatement()) {
                statement.executeUpdate("CREATE TABLE " + table + " (id bigserial PRIMARY KEY, "
                        + "batch_key varchar(36) NOT NULL, row_no integer NOT NULL, filter_rule text NOT NULL, "
                        + "source_a_name text NOT NULL, source_b_name text NOT NULL, row_json text NOT NULL)");
            } catch (SQLException ex) {
                if ("42P07".equals(ex.getSQLState())) {
                    throw new SmartDataAccessorException("Zieltabelle " + table + " existiert bereits. Wähle Anhängen.");
                }
                throw ex;
            }
        } else {
            checkSwacTable(connection, table);
        }
        if (rows.isEmpty()) {
            return;
        }

        String sourceA = sources == null ? "" : sources.sourceA();
        String sourceB = sources == null ? "" : sources.sourceB();
        StringBuilder payload = new StringBuilder("[");
        long bytes = 2;
        for (int i = 0; i < rows.size(); i++) {
            if (!(rows.get(i) instanceof JsonObject row)) {
                throw new SmartDataAccessorException("Jede Ergebniszeile muss ein JSON-Objekt sein.");
            }
            String exported = Json.createObjectBuilder().add("batch_key", batch.toString())
                    .add("row_no", i + 1).add("filter_rule", rule).add("source_a_name", sourceA)
                    .add("source_b_name", sourceB).add("row_json", row.toString()).build().toString();
            if (i > 0) {
                payload.append(',');
                bytes++;
            }
            bytes += exported.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > 5_000_000) {
                throw new SmartDataAccessorException("Der SWAC-Export überschreitet 5 MB.");
            }
            payload.append(exported);
        }
        String sql = "INSERT INTO " + table + " (batch_key, row_no, filter_rule, source_a_name, source_b_name, row_json)"
                + " SELECT * FROM json_to_recordset(CAST(? AS json)) AS r(batch_key text, row_no integer,"
                + " filter_rule text, source_a_name text, source_b_name text, row_json text)";
        try (PreparedStatement insert = connection.prepareStatement(sql)) {
            insert.setString(1, payload.append(']').toString());
            if (insert.executeUpdate() != rows.size()) {
                throw new SmartDataAccessorException("Die Zieltabelle hat nicht alle Ergebniszeilen übernommen.");
            }
        }
    }

    private static void checkSwacTable(Connection connection, String table)
            throws SQLException, SmartDataAccessorException {
        // Keep the checked structure stable until the job transaction completes.
        try (var lock = connection.createStatement()) {
            lock.execute("LOCK TABLE " + table + " IN ROW EXCLUSIVE MODE");
        } catch (SQLException ex) {
            if ("42P01".equals(ex.getSQLState())) {
                throw new SmartDataAccessorException("Zieltabelle " + table + " fehlt. Lege sie zuerst an.");
            }
            throw ex;
        }
        String sql = "SELECT a.attname, t.typname FROM pg_catalog.pg_attribute a "
                + "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid "
                + "JOIN pg_catalog.pg_type t ON t.oid = a.atttypid "
                + "WHERE c.oid = CAST(? AS regclass) AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped";
        int count = 0;
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, table);
            try (var fields = query.executeQuery()) {
                while (fields.next()) {
                    String type = fields.getString(2);
                    boolean valid = switch (fields.getString(1)) {
                        case "id", "row_no" -> type.matches("int[248]");
                        case "batch_key", "filter_rule", "source_a_name", "source_b_name", "row_json" ->
                            "text".equals(type) || "varchar".equals(type);
                        default -> false;
                    };
                    if (!valid) {
                        throw new SmartDataAccessorException("Ungültige Spalte " + fields.getString(1)
                                + " im SWAC-Ziel " + table + ".");
                    }
                    count++;
                }
            }
        }
        if (count != 7) {
            throw new SmartDataAccessorException("Die Tabelle " + table + " entspricht nicht dem SWAC-Ergebnisformat.");
        }
    }

    private static String mergeTypes(String current, String next) {
        if (current.isEmpty()) {
            return next;
        }
        return next.isEmpty() || current.equals(next) ? current : "jsonb";
    }

    private static String identifier(String name) throws SmartDataAccessorException {
        if (name.isBlank() || name.indexOf(0) >= 0 || name.getBytes(StandardCharsets.UTF_8).length > 63) {
            throw new SmartDataAccessorException("Invalid PostgreSQL identifier in pipeline result.");
        }
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }
}
