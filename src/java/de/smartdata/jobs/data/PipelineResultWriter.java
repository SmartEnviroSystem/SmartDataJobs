package de.smartdata.jobs.data;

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

/** Creates one PostgreSQL result table in the current JobTransaction. */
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
