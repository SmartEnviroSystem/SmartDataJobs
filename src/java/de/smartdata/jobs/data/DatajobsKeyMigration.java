package de.smartdata.jobs.data;

import de.smartdata.jobs.config.Configuration;
import jakarta.json.Json;
import jakarta.json.JsonObject;
import java.sql.SQLException;
import java.sql.Statement;

/** Only these two reference tables may be altered by the setup page. */
public enum DatajobsKeyMigration {
    JOBS("smartmonitoring.datajobs"),
    OBJECTS("smartmonitoring.tbl_observedobject");

    private final String table;

    DatajobsKeyMigration(String table) {
        this.table = table;
    }

    public JsonObject run(String target, JsonObject expected) throws SQLException {
        // Never fall back to the default pool for a missing target configuration.
        String jndi = new Configuration(target).getProperty("postgres.jndi");
        if (jndi == null || jndi.isBlank()) {
            throw new IllegalStateException("Keine Datenbank für diese SmartData-Instanz konfiguriert.");
        }
        SmartDataAccessor accessor = new SmartDataAccessor("/" + target);
        if (!jndi.equals(accessor.getJndi())) {
            throw new IllegalStateException("Die Datenbankkonfiguration hat sich geändert.");
        }
        try (var connection = accessor.getConnection()) {
            if (connection == null) {
                throw new SQLException("Keine Verbindung zur SmartData-Datenbank.");
            }
            connection.setAutoCommit(false);
            try (var sql = connection.createStatement()) {
                if (expected != null) {
                    if (!"ready".equals(expected.getString("status", "")) || !target.equals(expected.getString("target", ""))
                            || !table.equals(expected.getString("table", ""))) {
                        throw new IllegalStateException("Bitte zuerst eine gültige Vorschau laden.");
                    }
                    sql.execute("LOCK TABLE " + table + " IN ACCESS EXCLUSIVE MODE NOWAIT");
                }
                JsonObject plan = preview(sql, target);
                if (expected != null) {
                    if (!plan.equals(expected)) {
                        throw new IllegalStateException("Die Vorschau ist veraltet. Bitte erneut prüfen.");
                    }
                    sql.execute("ALTER TABLE " + table + " ADD PRIMARY KEY (id)");
                    plan = preview(sql, target);
                    if (!"present".equals(plan.getString("status"))) {
                        throw new IllegalStateException("Der neue Schlüssel konnte nicht bestätigt werden.");
                    }
                }
                connection.commit();
                return plan;
            } catch (SQLException | RuntimeException ex) {
                connection.rollback();
                throw ex;
            }
        }
    }

    JsonObject preview(Statement sql, String target) throws SQLException {
        var result = Json.createObjectBuilder().add("target", target).add("table", table);
        try (var row = sql.executeQuery("""
                SELECT current_database(), t.oid::text, a.attnum,
                       EXISTS (SELECT FROM pg_index i WHERE i.indrelid = t.oid
                           AND i.indisunique AND i.indisvalid AND i.indimmediate
                           AND i.indpred IS NULL AND i.indnkeyatts = 1 AND i.indkey[0] = a.attnum),
                       EXISTS (SELECT FROM pg_constraint c WHERE c.conrelid = t.oid AND c.contype = 'p')
                FROM (SELECT to_regclass('%s')::oid AS oid) t
                LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attname = 'id' AND NOT a.attisdropped
                """.formatted(table))) {
            row.next();
            result.add("database", row.getString(1));
            if (row.getString(2) == null) {
                return result.add("status", "missingTable").build();
            }
            result.add("tableId", row.getString(2));
            if (row.getObject(3) == null) {
                return result.add("status", "missingId").build();
            }
            if (row.getBoolean(4)) {
                return result.add("status", "present").build();
            }
            if (row.getBoolean(5)) {
                return result.add("status", "otherKey").build();
            }
        }
        try (var row = sql.executeQuery("""
                WITH counts AS (
                    SELECT id, count(*) AS n,
                           string_agg(DISTINCT tableoid::regclass::text, ', ') AS sources
                    FROM %s
                    GROUP BY id
                ), totals AS (
                    SELECT coalesce(sum(n), 0) AS total,
                           coalesce(sum(n) FILTER (WHERE id IS NULL), 0) AS missing,
                           coalesce(sum(n - 1) FILTER (WHERE id IS NOT NULL), 0) AS extra
                    FROM counts
                )
                SELECT total, missing, extra, id::text, n, sources
                FROM totals LEFT JOIN counts ON id IS NOT NULL AND n > 1
                ORDER BY n DESC, counts.id LIMIT 20
                """.formatted(table))) {
            row.next();
            long total = row.getLong(1);
            long nulls = row.getLong(2);
            long duplicates = row.getLong(3);
            var examples = Json.createArrayBuilder();
            do {
                if (row.getString(4) != null) {
                    examples.add(Json.createObjectBuilder().add("id", row.getString(4))
                            .add("count", row.getLong(5)).add("sources", row.getString(6)));
                }
            } while (row.next());
            return result.add("rows", total).add("nulls", nulls).add("duplicates", duplicates)
                    .add("duplicateIds", examples)
                    .add("status", nulls == 0 && duplicates == 0 ? "ready" : "invalidIds").build();
        }
    }
}
