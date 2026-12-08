package de.smartdata.jobs.data;

import jakarta.json.Json;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObject;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Plans and applies the PostgreSQL timer upgrade inside the caller's transaction. */
public final class CronTimerMigration {

    private static final List<Integer> CADENCES = cadences();

    private final SmartDataAccessor accessor;
    private final String storage;
    private final String collection;
    private final String jobs;
    private final String pipelines;
    private final String edges;

    public CronTimerMigration(SmartDataAccessor accessor, String storage, String collection) {
        this.accessor = accessor;
        this.storage = storage;
        this.collection = collection;
        jobs = SmartDataAccessor.qualifiedTable(storage, collection);
        pipelines = SmartDataAccessor.qualifiedTable(storage, collection + "_pipelines");
        edges = SmartDataAccessor.qualifiedTable(storage, collection + "_edges");
    }

    public void checkPrerequisites() throws SmartDataAccessorException {
        try (var connection = connection(); var statement = connection.prepareStatement("""
                SELECT to_regclass(?) IS NOT NULL AND to_regclass(?) IS NOT NULL
                   AND to_regclass(?) IS NOT NULL AND to_regclass(?) IS NULL
                """)) {
            statement.setString(1, jobs);
            statement.setString(2, pipelines);
            statement.setString(3, edges);
            statement.setString(4, SmartDataAccessor.qualifiedTable(storage, collection + "_chain"));
            try (var rows = statement.executeQuery()) {
                rows.next();
                if (!rows.getBoolean(1)) {
                    throw new IllegalStateException("Richte zuerst das Pipeline-Schema ein (AddPipelines.sql für Altinstallationen).");
                }
            }
        } catch (SQLException ex) {
            throw failure(ex);
        }
    }

    public boolean needsMigration() throws SmartDataAccessorException {
        String sql = """
                SELECT count(*) FILTER (WHERE table_name = ? AND column_name = 'timercron') = 0
                    OR count(*) FILTER (WHERE column_name <> 'timercron') > 0
                FROM information_schema.columns
                WHERE table_schema = ?
                  AND ((table_name = ? AND column_name IN ('start', 'stop', 'repeatsecs'))
                    OR (table_name = ? AND column_name IN ('timercron', 'timerrepeatsecs')))
                """;
        try (var connection = connection(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, collection + "_pipelines");
            statement.setString(2, storage);
            statement.setString(3, collection);
            statement.setString(4, collection + "_pipelines");
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getBoolean(1);
            }
        } catch (SQLException ex) {
            throw failure(ex);
        }
    }

    public JsonObject plan(LocalDateTime anchor, boolean needed) throws SmartDataAccessorException {
        JsonArrayBuilder timers = Json.createArrayBuilder();
        JsonArrayBuilder standalone = Json.createArrayBuilder();
        JsonArrayBuilder unassigned = Json.createArrayBuilder();
        if (needed) {
            try (var connection = connection(); var statement = connection.createStatement()) {
                try (var rows = statement.executeQuery("""
                        SELECT e.id FROM %s e LEFT JOIN %s p ON p.id = e.chainid
                        WHERE p.id IS NULL ORDER BY e.id
                        """.formatted(edges, pipelines))) {
                    while (rows.next()) {
                        unassigned.add(rows.getLong(1));
                    }
                }
                try (var rows = statement.executeQuery("""
                        SELECT id, name, timerstart, timerstop,
                               (to_jsonb(p)->>'timerrepeatsecs')::int AS seconds
                        FROM %s p
                        WHERE (to_jsonb(p)->>'timerrepeatsecs')::int > 0
                          AND coalesce(btrim(to_jsonb(p)->>'timercron'), '') = ''
                        ORDER BY id
                        """.formatted(pipelines))) {
                    while (rows.next()) {
                        int seconds = rows.getInt("seconds");
                        int cadence = closestCadence(seconds);
                        LocalDateTime start = rows.getObject("timerstart", LocalDateTime.class);
                        LocalDateTime stop = rows.getObject("timerstop", LocalDateTime.class);
                        LocalDateTime timerAnchor = start == null ? anchor : start;
                        timers.add(Json.createObjectBuilder()
                                .add("id", Long.toString(rows.getLong("id"))).add("name", rows.getString("name"))
                                .add("seconds", seconds).add("cadence", cadence)
                                .add("start", timerAnchor.toString()).add("stop", stop == null ? "" : stop.toString())
                                .add("cron", expression(cadence, timerAnchor)));
                    }
                }
                try (var rows = statement.executeQuery("""
                        SELECT j.id, j.name, to_jsonb(j)->>'start' AS start,
                               to_jsonb(j)->>'stop' AS stop,
                               coalesce((to_jsonb(j)->>'repeatsecs')::int, 0) AS seconds
                        FROM %s j
                        WHERE (to_jsonb(j)->>'start' IS NOT NULL OR to_jsonb(j)->>'stop' IS NOT NULL
                            OR coalesce((to_jsonb(j)->>'repeatsecs')::int, 0) <> 0)
                          AND NOT EXISTS (
                            SELECT 1 FROM %s p WHERE p.startjob_id = j.id
                              AND (to_jsonb(p)->>'timerstart') IS NOT DISTINCT FROM (to_jsonb(j)->>'start')
                              AND (to_jsonb(p)->>'timerstop') IS NOT DISTINCT FROM (to_jsonb(j)->>'stop')
                              AND coalesce((to_jsonb(p)->>'timerrepeatsecs')::int, 0)
                                = coalesce((to_jsonb(j)->>'repeatsecs')::int, 0)
                          )
                        ORDER BY j.id
                        """.formatted(jobs, pipelines))) {
                    while (rows.next()) {
                        String start = rows.getString("start");
                        String stop = rows.getString("stop");
                        standalone.add(Json.createObjectBuilder()
                                .add("id", Long.toString(rows.getLong("id"))).add("name", rows.getString("name"))
                                .add("seconds", rows.getInt("seconds"))
                                .add("start", start == null ? "" : start).add("stop", stop == null ? "" : stop));
                    }
                }
            } catch (SQLException ex) {
                throw failure(ex);
            }
        }
        return Json.createObjectBuilder().add("anchor", anchor.toString()).add("needed", needed)
                .add("timers", timers).add("standalone", standalone).add("unassigned", unassigned).build();
    }

    public void apply(JsonObject plan) throws SmartDataAccessorException {
        if (!plan.getJsonArray("unassigned").isEmpty()) {
            throw new IllegalStateException("Ordne die verbliebenen Verbindungen zuerst einer Pipeline zu.");
        }
        try (var connection = connection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE " + pipelines + " ADD COLUMN IF NOT EXISTS timercron varchar");
            try (var update = connection.prepareStatement(
                    "UPDATE " + pipelines + " SET timercron = ?, timerstart = ? WHERE id = ?")) {
                for (JsonObject timer : plan.getJsonArray("timers").getValuesAs(JsonObject.class)) {
                    update.setString(1, timer.getString("cron"));
                    update.setObject(2, LocalDateTime.parse(timer.getString("start")));
                    update.setLong(3, Long.parseLong(timer.getString("id")));
                    update.addBatch();
                }
                update.executeBatch();
            }
            String foreignKey = collection + "_edges_datajobs_pipelines_fk";
            try (var constraint = connection.prepareStatement("""
                    SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass(?)
                      AND conname = ? AND NOT convalidated
                    """)) {
                constraint.setString(1, edges);
                constraint.setString(2, foreignKey);
                try (var rows = constraint.executeQuery()) {
                    if (rows.next()) {
                        statement.execute("ALTER TABLE " + edges + " VALIDATE CONSTRAINT "
                                + SmartDataAccessor.quoteIdentifier(foreignKey));
                    }
                }
            }
            statement.execute("ALTER TABLE " + pipelines + " DROP COLUMN IF EXISTS timerrepeatsecs");
            statement.execute("ALTER TABLE " + jobs
                    + " DROP COLUMN IF EXISTS \"start\", DROP COLUMN IF EXISTS \"stop\", DROP COLUMN IF EXISTS repeatsecs");
        } catch (SQLException ex) {
            throw failure(ex);
        }
    }

    private Connection connection() throws SmartDataAccessorException {
        Connection connection = accessor.getConnection();
        if (connection == null) {
            throw new SmartDataAccessorException("Keine Verbindung zur SmartData-Datenbank.");
        }
        return connection;
    }

    private static SmartDataAccessorException failure(SQLException ex) {
        return new SmartDataAccessorException("Cron-Migration fehlgeschlagen: " + ex.getMessage());
    }

    private static List<Integer> cadences() {
        List<Integer> result = new ArrayList<>();
        for (int step = 1; step < 60; step++) {
            if (60 % step == 0) {
                result.add(step);
                result.add(60 * step);
            }
            if (24 % step == 0) {
                result.add(3600 * step);
            }
        }
        result.add(86400);
        result.add(604800);
        return List.copyOf(result);
    }

    private static int closestCadence(int seconds) {
        return CADENCES.stream().min(Comparator.<Integer>comparingLong(step -> Math.abs((long) step - seconds))
                .thenComparing(Comparator.reverseOrder())).orElseThrow();
    }

    private static String expression(int cadence, LocalDateTime anchor) {
        LocalDateTime phase = anchor.getNano() == 0 ? anchor : anchor.plusSeconds(1).withNano(0);
        int second = phase.getSecond();
        int minute = phase.getMinute();
        int hour = phase.getHour();
        if (cadence < 60) {
            return field(cadence, second, 59) + " * * * * *";
        }
        String leadingSecond = second == 0 ? "" : second + " ";
        if (cadence < 3600) {
            return leadingSecond + field(cadence / 60, minute, 59) + " * * * *";
        }
        if (cadence < 86400) {
            return leadingSecond + minute + " " + field(cadence / 3600, hour, 23) + " * * *";
        }
        return leadingSecond + minute + " " + hour + " * * "
                + (cadence == 604800 ? phase.getDayOfWeek().getValue() % 7 : "*");
    }

    private static String field(int step, int value, int max) {
        if (step == 1) {
            return "*";
        }
        int offset = value % step;
        return (offset == 0 ? "*" : offset + "-" + max) + "/" + step;
    }
}
