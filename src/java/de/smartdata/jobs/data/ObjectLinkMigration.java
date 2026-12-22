package de.smartdata.jobs.data;

import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonObject;
import jakarta.json.JsonString;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** Links jobs to the monitoring objects whose collections they use, inside the caller's transaction. */
public final class ObjectLinkMigration {

    private static final String BASE = "http://localhost:8080";

    private record MonitoringObject(long id, String name) {}

    private final SmartDataAccessor accessor;
    private final String smartdataurl;
    private final String storage;
    private final String collection;
    private final String jobs;
    private final String links;
    private final String objects;

    public ObjectLinkMigration(SmartDataAccessor accessor, String smartdataurl, String storage, String collection) {
        this.accessor = accessor;
        this.smartdataurl = instance(smartdataurl);
        this.storage = storage;
        this.collection = collection;
        jobs = SmartDataAccessor.qualifiedTable(storage, collection);
        links = SmartDataAccessor.qualifiedTable(storage, collection + "_join_oo");
        objects = SmartDataAccessor.qualifiedTable(storage, "tbl_observedobject");
    }

    /** Lists the missing links. Existing links are never changed. */
    public JsonObject plan(JsonArray jobEffects) throws SmartDataAccessorException {
        JsonArrayBuilder missing = Json.createArrayBuilder();
        JsonArrayBuilder failed = Json.createArrayBuilder();
        Set<String> shared = new TreeSet<>();
        boolean tableExists;
        try (var connection = connection()) {
            tableExists = exists(connection, links);
            Map<String, MonitoringObject> owners = owners(connection);
            Set<String> known = tableExists ? existing(connection) : new HashSet<>();
            for (JsonObject job : jobEffects.getValuesAs(JsonObject.class)) {
                long jobId = job.getJsonNumber("id").longValue();
                String jobName = text(job, "name");
                JsonArray effects = job.getJsonArray("effects");
                if (effects == null) {
                    failed.add(jobName + " (#" + jobId + ")");
                    continue;
                }
                for (JsonObject effect : effects.getValuesAs(JsonObject.class)) {
                    String used = text(effect, "collection");
                    if (used == null || !storage.equals(text(effect, "storage")) || !owners.containsKey(used)
                            || smartdataurl == null || !smartdataurl.equals(instance(text(effect, "smartdataurl")))) {
                        continue;
                    }
                    MonitoringObject object = owners.get(used);
                    if (object == null) {
                        shared.add(used);
                    } else if (known.add(jobId + ":" + object.id())) {
                        missing.add(Json.createObjectBuilder()
                                .add("job", Long.toString(jobId)).add("jobname", String.valueOf(jobName))
                                .add("object", Long.toString(object.id())).add("objectname", String.valueOf(object.name()))
                                .add("collection", used));
                    }
                }
            }
        } catch (SQLException ex) {
            throw failure(ex);
        }
        return Json.createObjectBuilder().add("tableExists", tableExists).add("links", missing)
                .add("shared", Json.createArrayBuilder(shared)).add("failed", failed).build();
    }

    public void apply(JsonObject plan) throws SmartDataAccessorException {
        try (var connection = connection()) {
            try (var insert = connection.prepareStatement("INSERT INTO " + links + " (datajob_id, oo_id) VALUES (?, ?)")) {
                for (JsonObject link : plan.getJsonArray("links").getValuesAs(JsonObject.class)) {
                    insert.setLong(1, Long.parseLong(link.getString("job")));
                    insert.setLong(2, Long.parseLong(link.getString("object")));
                    insert.addBatch();
                }
                insert.executeBatch();
            }
        } catch (SQLException ex) {
            throw failure(ex);
        }
    }

    /** Creates the table when needed and keeps other writers out until the transaction ends. */
    public void prepare() throws SmartDataAccessorException {
        try (var connection = connection(); var statement = connection.createStatement()) {
            if (!exists(connection, links)) {
                statement.execute("""
                        CREATE TABLE %s (
                            id bigserial PRIMARY KEY,
                            datajob_id int8 NOT NULL,
                            oo_id int8 NOT NULL,
                            CONSTRAINT %s FOREIGN KEY (datajob_id) REFERENCES %s(id) ON UPDATE CASCADE ON DELETE CASCADE,
                            CONSTRAINT %s FOREIGN KEY (oo_id) REFERENCES %s(id) ON UPDATE CASCADE ON DELETE CASCADE
                        )""".formatted(links,
                        SmartDataAccessor.quoteIdentifier(collection + "_join_oo_datajobs_id_datajob_id"), jobs,
                        SmartDataAccessor.quoteIdentifier(collection + "_join_oo_tbl_observedobject_id_oo_id"), objects));
            }
            statement.execute("LOCK TABLE " + links + " IN SHARE ROW EXCLUSIVE MODE");
        } catch (SQLException ex) {
            throw failure(ex);
        }
    }

    /** Maps each collection to its object, or to null when several objects share it. */
    private Map<String, MonitoringObject> owners(Connection connection) throws SQLException {
        Map<String, MonitoringObject> owners = new HashMap<>();
        try (var statement = connection.createStatement(); var rows = statement.executeQuery("""
                SELECT id, name, to_jsonb(o)->>'data_collection', to_jsonb(o)->>'meta_collection'
                FROM %s o ORDER BY id
                """.formatted(objects))) {
            while (rows.next()) {
                MonitoringObject object = new MonitoringObject(rows.getLong(1), rows.getString(2));
                Set<String> used = new HashSet<>();
                for (int column = 3; column <= 4; column++) {
                    String name = rows.getString(column);
                    if (name != null && !name.isBlank() && used.add(name)) {
                        owners.put(name, owners.containsKey(name) ? null : object);
                    }
                }
            }
        }
        return owners;
    }

    private Set<String> existing(Connection connection) throws SQLException {
        Set<String> existing = new HashSet<>();
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT datajob_id, oo_id FROM " + links)) {
            while (rows.next()) {
                existing.add(rows.getLong(1) + ":" + rows.getLong(2));
            }
        }
        return existing;
    }

    private static boolean exists(Connection connection, String table) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            statement.setString(1, table);
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getBoolean(1);
            }
        }
    }

    private static String text(JsonObject object, String key) {
        return object.get(key) instanceof JsonString value ? value.getString() : null;
    }

    private static String instance(String url) {
        if (url == null || url.isBlank()) {
            return null;
        }
        try {
            URI uri = URI.create(BASE).resolve(url.trim());
            return uri.getScheme() + "://" + uri.getRawAuthority() + uri.getRawPath().replaceAll("/+$", "");
        } catch (IllegalArgumentException | NullPointerException ex) {
            return null;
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
        return new SmartDataAccessorException("Objektverknüpfung fehlgeschlagen: " + ex.getMessage());
    }
}
