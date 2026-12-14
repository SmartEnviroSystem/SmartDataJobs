package de.smartdata.jobs.data;

import de.fhbielefeld.scl.logger.Logger;
import de.fhbielefeld.scl.logger.message.Message;
import de.fhbielefeld.scl.logger.message.MessageLevel;
import de.fhbielefeld.scl.rest.util.WebTargetCreator;
import de.smartdata.jobs.config.Configuration;
import de.ngi.restutils.DateTimeParser;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonValue;
import jakarta.json.stream.JsonParser;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import javax.naming.InitialContext;
import javax.naming.NamingException;
import javax.sql.DataSource;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import static jakarta.json.JsonValue.ValueType.FALSE;
import static jakarta.json.JsonValue.ValueType.NULL;
import static jakarta.json.JsonValue.ValueType.NUMBER;
import static jakarta.json.JsonValue.ValueType.STRING;
import static jakarta.json.JsonValue.ValueType.TRUE;
import java.net.NetworkInterface;
import java.util.StringJoiner;
import java.sql.Timestamp;
import java.util.regex.Matcher;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Methods for accessing a SmartData instance to get data. Aims to simplify the
 * access of SmartData from other Java programs
 *
 * @author Florian Fehring
 */
public class SmartDataAccessor {

    protected String smartdataurl = null;
    protected String jndi = null;
    protected DataSource ds = null;
    protected String smartdataRequest; // Contains last called URL

    /**
     * Optimized SmartDataAccessor for a samrtdata instance
     *
     * @param smartdataurl URL to SmartData instance
     */
    public SmartDataAccessor(String smartdataurl) {
        this.smartdataurl = smartdataurl;
        // Get SmartData instance name
        int lastSlash = smartdataurl.lastIndexOf("/");
        String smartdataname = smartdataurl;
        if (lastSlash >= 0) {
            smartdataname = smartdataurl.substring(lastSlash + 1);
        }
        // Load configuration for instance
        Configuration conf = new Configuration(smartdataname);
        this.jndi = conf.getProperty("postgres.jndi");
        if (this.jndi == null) {
            this.jndi = "jdbc/SmartData";
        }
        try {
            InitialContext ctx = new InitialContext();
            this.ds = (DataSource) ctx.lookup(this.jndi);
        } catch (NamingException ex) {
            Message msg = new Message("", MessageLevel.ERROR, "Could not access connection pool: " + ex.getLocalizedMessage());
            Logger.addMessage(msg);
        }
    }

    public String getJndi() {
        return this.jndi;
    }

    public Connection getConnection() {
        if (this.ds == null) {
            return null;
        }
        try {
            Connection tx = JobTransaction.connection(this.jndi, this.ds);
            return tx != null ? tx : this.ds.getConnection();
        } catch (SQLException ex) {
            Message msg = new Message("", MessageLevel.ERROR, "Could not conntect to database: " + ex.getLocalizedMessage());
            Logger.addMessage(msg);
        }
        return null;
    }

    public JsonArray fetchData(JsonObject params, JsonObjectBuilder result) throws SmartDataAccessorException {
        // Parse parameter
        String storage = null;
        String collection = null;
        String includes = null;
        String filter = null;
        String dateattr = null;
        LocalDateTime start = null;
        LocalDateTime end = null;
        String order = null;
        Long limit = null;
        if (params == null || params.isEmpty()) {
            throw new SmartDataAccessorException("Could not parse urlParams for SmartData parameters.");
        }

        storage = params.getString("storage", "public");
        collection = params.getString("collection", null);
        if (collection == null) {
            throw new SmartDataAccessorException("No collection given within urlParms.");
        }

        includes = params.getString("includes", null);
        filter = params.getString("filter", null);
        dateattr = params.getString("dateattr", null);
        String startStr = params.getString("start", null);
        if (startStr != null) {
            start = LocalDateTime.parse(startStr);
        }
        String endStr = params.getString("end", null);
        if (endStr != null) {
            end = LocalDateTime.parse(endStr);
        }
        order = params.getString("order", null);
        JsonNumber limitJson = params.getJsonNumber("size");
        if (limitJson != null) {
            limit = limitJson.longValue();
        } else {
            limit = 100L;
        }

        return this.fetchData(storage, collection, includes, filter, dateattr, start, end, order, limit, result);
    }

    /**
     * Get data from the SmartData and return it as JSON
     *
     * @param collection Collections name
     * @param storage Storages name
     * @param includes List of attributes that should be returned
     * @param filter Any filter statement accepted by SmartData
     * @param dateattr Attribute that stores date information (if start and end
     * should be used)
     * @param start Startdate to look at
     * @param end Enddate to look at
     * @param order Attribute name to order by
     * @param limit Number of datasets to fetch
     * @return JSON with available data
     * @throws de.smartdata.jobs.data.SmartDataAccessorException
     */
    public JsonArray fetchData(String storage, String collection,
            String includes, String filter,
            String dateattr, LocalDateTime start, LocalDateTime end,
            String order, Long limit, JsonObjectBuilder result) throws SmartDataAccessorException {
        de.ngi.logging.Logger.log();

        // Replace placeholders
        if (collection.contains("{mac}")) {
            try {
                String mac = getLocalMacAddress().orElse("000000000000").replace(":", "");
                collection = collection.replaceAll("\\{mac\\}", Matcher.quoteReplacement(mac));
            } catch (Exception e) {
                throw new SmartDataAccessorException("Could not get MAC-Address: " + e.getMessage());
            }
        }

        // Local direct db access
        Connection con = this.getConnection();
        if (con != null) {
            result.add("fetchMethod", "SmartDataAccessor/JDBC direct connection");
            if (includes == null) {
                includes = "*";
            }

            try {
                // Get columns and type info
                Map<String, String> columnTypes = new LinkedHashMap<>();
                PreparedStatement stmt = con.prepareStatement(
                        "SELECT column_name, udt_name FROM information_schema.columns "
                        + "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position");
                stmt.setString(1, storage);
                stmt.setString(2, collection);
                ResultSet rs = stmt.executeQuery();
                while (rs.next()) {
                    columnTypes.put(rs.getString("column_name"), rs.getString("udt_name"));
                }

                // Select columns to use
                List<String> selectedColumns;
                if ("*".equals(includes.trim())) {
                    selectedColumns = new ArrayList<>(columnTypes.keySet());
                } else {
                    selectedColumns = Arrays.stream(includes.split(","))
                            .map(String::trim)
                            .filter(columnTypes::containsKey) // validieren
                            .collect(Collectors.toList());
                }

                String cols = selectedColumns.stream()
                        .map(col -> "geometry".equalsIgnoreCase(columnTypes.get(col))
                        ? "ST_AsText(\"" + col + "\") AS \"" + col + "\""
                        : "\"" + col + "\"")
                        .collect(Collectors.joining(", "));

                // SQL-Abfrage mit einem Platzhalter für die Tabelle
                String sql = "SELECT " + cols + " FROM " + qualifiedTable(storage, collection);
                List<String> conditions = new ArrayList<>();

                if (dateattr != null && start != null && end != null) {
                    conditions.add(dateattr + " >= '" + start + "'");
                    conditions.add(dateattr + " <= '" + end + "'");
                }

                if (filter != null && !filter.isEmpty()) {
                    try {
                        conditions.add(buildFilterCondition(filter));
                    } catch (SmartDataAccessorException e) {
                        throw new SmartDataAccessorException("Invalid filter: " + e.getMessage());
                    }
                }

                if (!conditions.isEmpty()) {
                    sql += " WHERE " + String.join(" AND ", conditions);
                }

                if (order != null) {
                    sql += " ORDER BY " + order.replace(',', ' ');
                }
                if (limit != null) {
                    sql += " LIMIT " + limit;
                }
                PreparedStatement preparedStatement = con.prepareStatement(sql);
                // Abfrage ausführen
                ResultSet resultSet = preparedStatement.executeQuery();

                // Ergebnis in eine Liste von Maps umwandeln
                JsonArrayBuilder newdataarr = Json.createArrayBuilder();

                while (resultSet.next()) {
                    JsonObjectBuilder newdataset = Json.createObjectBuilder();

                    int columnCount = resultSet.getMetaData().getColumnCount();
                    for (int i = 1; i <= columnCount; i++) {
                        String colName = resultSet.getMetaData().getColumnName(i);
                        int colType = resultSet.getMetaData().getColumnType(i);

                        try {
                            switch (colType) {
                                case Types.BOOLEAN:
                                case Types.BIT:
                                    boolean boolVal = resultSet.getBoolean(i);
                                    if (!resultSet.wasNull()) {
                                        newdataset.add(colName, boolVal);
                                    }
                                    break;

                                case Types.INTEGER:
                                case Types.SMALLINT:
                                    int intVal = resultSet.getInt(i);
                                    if (!resultSet.wasNull()) {
                                        newdataset.add(colName, intVal);
                                    }
                                    break;

                                case Types.BIGINT:
                                    long longVal = resultSet.getLong(i);
                                    if (!resultSet.wasNull()) {
                                        newdataset.add(colName, longVal);
                                    }
                                    break;

                                case Types.FLOAT:
                                case Types.REAL:
                                    float floatVal = resultSet.getFloat(i);
                                    if (!resultSet.wasNull()) {
                                        newdataset.add(colName, floatVal);
                                    }
                                    break;

                                case Types.DOUBLE:
                                case Types.NUMERIC:
                                case Types.DECIMAL:
                                    double doubleVal = resultSet.getDouble(i);
                                    if (!resultSet.wasNull()) {
                                        newdataset.add(colName, doubleVal);
                                    }
                                    break;

                                case Types.TIMESTAMP:
                                case Types.TIMESTAMP_WITH_TIMEZONE:
                                    java.sql.Timestamp timestamp = resultSet.getTimestamp(i);
                                    if (timestamp != null) {
                                        newdataset.add(colName, timestamp.toString());
                                    }
                                    break;

                                case Types.DATE:
                                    java.sql.Date date = resultSet.getDate(i);
                                    if (date != null) {
                                        newdataset.add(colName, date.toString());
                                    }
                                    break;

                                case Types.VARCHAR:
                                case Types.CHAR:
                                case Types.LONGVARCHAR:
                                case Types.CLOB:
                                case Types.NVARCHAR:
                                case Types.NCHAR:
                                case Types.LONGNVARCHAR:
                                case Types.NCLOB:
                                    String strVal = resultSet.getString(i);
                                    if (strVal != null) {
                                        newdataset.add(colName, strVal);
                                    }
                                    break;

                                case Types.OTHER:
                                    // Für spezielle Typen wie PostGIS Geometry oder benutzerdefinierte Typen
                                    String otherVal = resultSet.getString(i);
                                    if (otherVal != null) {
                                        newdataset.add(colName, otherVal);
                                    }
                                    break;

                                default:
                                    System.out.println("Unsupported SQL type: " + colType + " for column " + colName);
                                    break;
                            }
                        } catch (SQLException ex) {
                            newdataset.add("error_" + colName, "Could not set value: " + ex.getLocalizedMessage());
                        }
                    }

                    newdataarr.add(newdataset);
                }

                resultSet.close();
                preparedStatement.close();

                JsonArray data = newdataarr.build();
                return data;
            } catch (SmartDataAccessorException | SQLException ex) {
                ex.printStackTrace();
                throw new SmartDataAccessorException("Could not get data from >" + collection + "< an sql error occured: " + ex.getLocalizedMessage());

            } finally {
                try {
                    con.close();
                } catch (SQLException ex) {
                    throw new SmartDataAccessorException("Could not close db connection. Possible memory leak." + ex.getLocalizedMessage());
                }
            }
        }
        return fetchDataViaRest(storage, collection, includes, filter, dateattr, start, end, order, limit, result);
    }

    /** Reads timestamp-matching sources as PostgreSQL JSON, like the SmartData records API. */
    public JsonArray fetchMatchingSource(String storage, String collection, int limit)
            throws SmartDataAccessorException {
        try (Connection connection = getConnection()) {
            if (connection == null) {
                return fetchDataViaRest(storage, collection, null, null, null, null, null, null,
                        (long) limit, Json.createObjectBuilder());
            }

            // Serialize in PostgreSQL so numeric IDs and offset-bearing timestamps keep their precision.
            String sql = "SELECT json_strip_nulls(row_to_json(source_row)) FROM (SELECT * FROM "
                    + qualifiedTable(storage, collection) + " LIMIT ?) AS source_row";
            JsonArrayBuilder records = Json.createArrayBuilder();
            try (PreparedStatement query = connection.prepareStatement(sql)) {
                query.setInt(1, limit);
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        try (var reader = Json.createReader(new StringReader(rows.getString(1)))) {
                            records.add(reader.readObject());
                        }
                    }
                }
            }
            return records.build();
        } catch (SQLException | jakarta.json.JsonException ex) {
            throw new SmartDataAccessorException("Quelle „" + collection + "“ konnte nicht gelesen werden: "
                    + ex.getMessage());
        }
    }

    /** Resolves the selected timestamp column's type on the same connection used for matching. */
    public String matchingTimestampType(String storage, String collection, String column)
            throws SmartDataAccessorException {
        try (Connection connection = getConnection()) {
            if (connection != null) {
                String sql = "SELECT data_type FROM information_schema.columns "
                        + "WHERE table_schema = ? AND table_name = ? AND column_name = ?";
                try (PreparedStatement query = connection.prepareStatement(sql)) {
                    query.setString(1, storage);
                    query.setString(2, collection);
                    query.setString(3, column);
                    try (ResultSet rows = query.executeQuery()) {
                        return rows.next() ? rows.getString(1) : "";
                    }
                }
            }

            WebTarget target = WebTargetCreator.createWebTarget(smartdataurl + "/smartdata", "collection")
                    .path(collection).queryParam("storage", storage);
            try (Response response = target.request(MediaType.APPLICATION_JSON).get()) {
                if (response.getStatus() != Response.Status.OK.getStatusCode()) {
                    throw new SmartDataAccessorException("Spalten der Quelle „" + collection
                            + "“ konnten nicht gelesen werden (HTTP " + response.getStatus() + ").");
                }
                try (var reader = Json.createReader(new StringReader(response.readEntity(String.class)))) {
                    JsonArray attributes = reader.readObject().getJsonArray("attributes");
                    if (attributes != null) {
                        for (JsonObject attribute : attributes.getValuesAs(JsonObject.class)) {
                            if (column.equals(attribute.getString("name", ""))) {
                                return attribute.getString("type", "");
                            }
                        }
                    }
                    return "";
                }
            }
        } catch (SQLException | jakarta.json.JsonException ex) {
            throw new SmartDataAccessorException("Zeitspalte der Quelle „" + collection + "“ konnte nicht geprüft werden.");
        }
    }

    private JsonArray fetchDataViaRest(String storage, String collection, String includes, String filter,
            String dateattr, LocalDateTime start, LocalDateTime end, String order, Long limit, JsonObjectBuilder result)
            throws SmartDataAccessorException {
        result.add("storeMethod", "SmartDataAccessor/REST-API connection");

        // Get information about file from SmartData
        WebTarget webTarget = WebTargetCreator.createWebTarget(
                smartdataurl + "/smartdata", "records")
                .path(collection)
                .queryParam("storage", storage);
        if (filter != null) {
            for (String condition : filter.split(";")) {
                webTarget = webTarget.queryParam("filter", condition);
            }
        }
        if (includes != null) {
            webTarget = webTarget.queryParam("includes", includes);
        }
        if (start != null && end != null) {
            webTarget = webTarget.queryParam("filter", dateattr + ",gt," + start);
            webTarget = webTarget.queryParam("filter", dateattr + ",lt," + end);
        }
        if (order != null) {
            webTarget = webTarget.queryParam("order", order);
        }
        if (limit != null) {
            webTarget = webTarget.queryParam("size", limit);
        }
        de.ngi.logging.Logger.log("Try get data over REST API...");
        // Note request URI for documentation
        this.smartdataRequest = webTarget.getUri().toString();
        try (Response response = webTarget.request(MediaType.APPLICATION_JSON).get()) {
            if (response.getStatus() != Response.Status.OK.getStatusCode()) {
                throw new SmartDataAccessorException("Could not access >" + webTarget.getUri() + "< returned status: " + response.getStatus());
            }
            try (var reader = Json.createReader(new StringReader(response.readEntity(String.class)))) {
                JsonValue records = reader.readObject().get("records");
                if (records == JsonValue.NULL) {
                    return JsonValue.EMPTY_JSON_ARRAY;
                }
                if (records instanceof JsonArray array) {
                    return array;
                }
                throw new SmartDataAccessorException("Could not get records from >" + webTarget.getUri() + "<.");
            }
        }
    }

    public void createPipelineResult(String storage, String collection, JsonArray rows)
            throws SmartDataAccessorException {
        try (Connection connection = getConnection()) {
            if (connection == null || connection.getAutoCommit()) {
                throw new SmartDataAccessorException("Pipeline output requires a local JDBC job transaction.");
            }
            PipelineResultWriter.write(connection, storage, collection, rows);
        } catch (SQLException ex) {
            throw new SmartDataAccessorException("Could not save pipeline result: " + ex.getMessage());
        }
    }

    public JsonArray loadOutputReference(JsonObject reference)
            throws SmartDataAccessorException {
        String storage = reference.getString("storage", null);
        String collection = reference.getString("collection", null);
        JsonArray ids = reference.getJsonArray("ids");
        if (storage == null || storage.isBlank() || collection == null
                || !collection.matches("[A-Za-z0-9_.-]{1,128}") || ids == null || ids.isEmpty()) {
            throw new SmartDataAccessorException("Previous job contains an invalid outputRef.");
        }
        JsonArrayBuilder records = Json.createArrayBuilder();
        for (JsonValue value : ids) {
            long id = value instanceof JsonNumber number ? exactPositiveId(number) : -1;
            if (id < 1) {
                throw new SmartDataAccessorException("Previous job outputRef contains an invalid SmartData id.");
            }
            records.add(fetchRecordById(storage, collection, id));
        }
        return records.build();
    }

    private long exactPositiveId(JsonNumber number) throws SmartDataAccessorException {
        try {
            return number.longValueExact();
        } catch (ArithmeticException ex) {
            throw new SmartDataAccessorException("Previous job outputRef contains an invalid SmartData id.");
        }
    }

    /** Loads one SmartData record by its numeric identity through the REST API. */
    public JsonObject fetchRecordById(String storage, String collection, long id) throws SmartDataAccessorException {
        WebTarget target = WebTargetCreator.createWebTarget(smartdataurl + "/smartdata", "records")
                .path(collection).path(Long.toString(id)).queryParam("storage", storage);
        this.smartdataRequest = target.getUri().toString();
        try (Response response = target.request(MediaType.APPLICATION_JSON).get()) {
            if (response.getStatus() != Response.Status.OK.getStatusCode()) {
                throw new SmartDataAccessorException("Could not load SmartData record >" + id
                        + "< from >" + collection + "<; status: " + response.getStatus());
            }
            try (var reader = Json.createReader(new StringReader(response.readEntity(String.class))) ) {
                JsonObject body = reader.readObject();
                JsonValue records = body.get("records");
                if (records instanceof JsonString text) {
                    try (var recordsReader = Json.createReader(new StringReader(text.getString()))) {
                        JsonArray array = recordsReader.readArray();
                        if (!array.isEmpty() && array.get(0) instanceof JsonObject record) {
                            return record;
                        }
                    }
                } else if (records instanceof JsonArray array && !array.isEmpty()
                        && array.get(0) instanceof JsonObject record) {
                    return record;
                } else if (records instanceof JsonObject record) {
                    return record;
                }
                throw new SmartDataAccessorException("SmartData record >" + id + "< was not found in >" + collection + "<.");
            }
        } catch (SmartDataAccessorException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new SmartDataAccessorException("Could not parse SmartData record >" + id + "<: " + ex.getLocalizedMessage());
        }
    }

    /**
     * Gets a list of available collections on the smartdata
     *
     * @param storage Name of the storage to look at
     * @return List of collection names
     * @throws de.smartdata.jobs.data.SmartDataAccessorException
     */
    public List<String> fetchCollectons(String storage) throws SmartDataAccessorException {
        // Get information about file from SmartData
        WebTarget webTarget = WebTargetCreator.createWebTarget(
                this.smartdataurl + "/smartdata", "storage")
                .path("getCollections")
                .queryParam("name", storage);

        // Note request URI for documentation
        this.smartdataRequest = webTarget.getUri().toString();

        Response response = webTarget.request(MediaType.APPLICATION_JSON).get();
        String responseText = response.readEntity(String.class);
        if (Response.Status.OK.getStatusCode() == response.getStatus()) {
            JsonParser parser = Json.createParser(new StringReader(responseText));
            parser.next();
            JsonArray list = parser.getObject().getJsonArray("list");
            if (list == null) {
                throw new SmartDataAccessorException("Could not get storages from >" + webTarget.getUri() + "< retuned no >list<");
            }
            List<String> collections = new ArrayList<>();
            for (JsonValue curVal : list) {
                collections.add(curVal.asJsonObject().getString("name"));
            }
            return collections;
        } else {
            throw new SmartDataAccessorException("Could not access >" + webTarget.getUri() + "< returned status: " + responseText);
        }
    }

    /**
     * Get the size of the collection in byte
     *
     * @param collection Collections name
     * @param storage Storages name
     * @return bytes of sotrage useage (estimated)
     * @throws SmartDataAccessorException
     */
    public long fetchSize(String collection, String storage) throws SmartDataAccessorException {

        // Replace placeholders
        if (collection.contains("{mac}")) {
            try {
                String mac = getLocalMacAddress().orElse("000000000000").replace(":", "");
                collection = collection.replaceAll("\\{mac\\}", Matcher.quoteReplacement(mac));
            } catch (Exception e) {
                throw new SmartDataAccessorException("Could not get MAC-Address: " + e.getMessage());
            }
        }

        // Local direct db access
        Connection con = this.getConnection();
        if (con != null) {
            try {
                // SQL-Abfrage mit einem Platzhalter für die Tabelle
                String sql = "SELECT pg_relation_size('\"" + storage + "\".\"" + collection + "\"')";
                long bytes;
                // Abfrage ausführen
                try (PreparedStatement preparedStatement = con.prepareStatement(sql); ResultSet resultSet = preparedStatement.executeQuery()) {
                    // Ergebnis verarbeiten
                    bytes = 0L;
                    if (resultSet.next()) {
                        bytes = resultSet.getLong(1);
                    }
                }
                return bytes;
            } catch (Exception ex) {
                ex.printStackTrace();
                throw new SmartDataAccessorException("Could not get data from >" + collection + "< an sql error occured: " + ex.getLocalizedMessage());

            } finally {
                try {
                    con.close();
                } catch (SQLException ex) {
                    throw new SmartDataAccessorException("Could not close db connection. Possible memory leak." + ex.getLocalizedMessage());
                }
            }
        }

        throw new SmartDataAccessorException("Could not get size for >" + this.smartdataurl + "<: Size fetching is currently not supported for databases accessable only over SmartData.");
    }

    public String getSmartdataRequest() {
        return this.smartdataRequest;
    }

    /**
     * Saves data to the database
     *
     * @deprecated Should be replaced by useage of saveData()
     *
     * @param smartdataurl
     * @param collection
     * @param storage
     * @param datajob_id
     * @param data
     * @param haserror
     * @throws SmartDataAccessorException
     */
    public void saveDataSpecial(String smartdataurl, String collection, String storage, Long datajob_id, JsonObject data, boolean haserror, boolean wastimeout) throws SmartDataAccessorException {
        de.ngi.logging.Logger.log();
        Connection con = this.getConnection();
        if (con != null) {
            String insertQuery = "INSERT INTO smartmonitoring.datajobs_log (datajob_id, result, iserror, wastimeout, ts) VALUES (?, ?, ?, ?, now())";

            try {
                PreparedStatement preparedStatement = con.prepareStatement(insertQuery);
                // Parameter setzen
                preparedStatement.setLong(1, datajob_id);
                preparedStatement.setString(2, data.toString());
                preparedStatement.setBoolean(3, haserror);
                preparedStatement.setBoolean(4, wastimeout);

                int rowsInserted = preparedStatement.executeUpdate();
                if (rowsInserted > 0) {
                    de.ngi.logging.Logger.log("Succsessfull added dataset");
                } else {
                    de.ngi.logging.Logger.log("No new dataset created");
                }
            } catch (SQLException ex) {
                de.ngi.logging.Logger.log("Error saveing in database: " + ex.getLocalizedMessage());
                ex.printStackTrace();
                throw new SmartDataAccessorException("Could not create new dataset: " + ex.getLocalizedMessage());
            } finally {
                try {
                    con.close();
                } catch (SQLException ex) {
                    throw new SmartDataAccessorException("Could not close db connection. Possible memory leak." + ex.getLocalizedMessage());
                }
            }
        } else {
            de.ngi.logging.Logger.log("Could not save dataset, no connection available.");
        }
    }

    private static String qualifiedTable(String storage, String collection) {
        return "\"" + storage.replace("\"", "\"\"") + "\".\"" + collection.replace("\"", "\"\"") + "\"";
    }

    /** Sets up the tables of an old installation in the caller's migration transaction. */
    public JsonObject prepareLegacyPipelineSchema(String ddl) throws SmartDataAccessorException {
        String sql = """
                SELECT to_regclass('smartmonitoring.datajobs') IS NOT NULL AS jobs,
                       to_regclass('smartmonitoring.datajobs_log') IS NOT NULL AS log,
                       to_regclass('smartmonitoring.datajobs_chain') IS NOT NULL AS legacy_edges,
                       to_regclass('smartmonitoring.datajobs_edges') IS NOT NULL AS edges,
                       to_regclass('smartmonitoring.datajobs_pipelines') IS NOT NULL AS pipelines,
                       (SELECT count(*) = 2 FROM information_schema.columns
                        WHERE table_schema = 'smartmonitoring' AND table_name IN ('datajobs_edges', 'datajobs_log')
                          AND column_name = 'chainid' AND data_type = 'bigint') AS chain_ids,
                       EXISTS (SELECT 1 FROM pg_constraint fk JOIN pg_attribute col
                               ON col.attrelid = fk.conrelid AND fk.conkey = ARRAY[col.attnum]
                               WHERE fk.contype = 'f' AND col.attname = 'chainid'
                                 AND fk.conrelid = to_regclass('smartmonitoring.datajobs_edges')
                                 AND fk.confrelid = to_regclass('smartmonitoring.datajobs_pipelines')) AS foreign_key
                """;
        try (Connection con = getConnection()) {
            if (con == null || con.getAutoCommit()) {
                throw new SmartDataAccessorException("Keine Verbindung für die Pipeline-Migration.");
            }
            boolean needed;
            boolean bothEdgeTables;
            try (var statement = con.createStatement(); var rows = statement.executeQuery(sql)) {
                rows.next();
                if (!rows.getBoolean("jobs") || !rows.getBoolean("log")
                        || (!rows.getBoolean("edges") && !rows.getBoolean("legacy_edges"))) {
                    throw new IllegalStateException("Die Jobtabellen fehlen. Installiere zuerst das Basis-Preset.");
                }
                bothEdgeTables = rows.getBoolean("edges") && rows.getBoolean("legacy_edges");
                needed = !rows.getBoolean("edges") || !rows.getBoolean("pipelines")
                        || !rows.getBoolean("chain_ids") || !rows.getBoolean("foreign_key");
            }
            JsonObjectBuilder schema = Json.createObjectBuilder().add("needed", needed || bothEdgeTables);
            if (bothEdgeTables) {
                schema.add("edgeRecovery", recoverEdgeTables(con));
            }
            if (needed || bothEdgeTables) {
                try (var statement = con.createStatement()) {
                    statement.execute(ddl);
                }
            }
            return schema.build();
        } catch (SQLException ex) {
            throw new SmartDataAccessorException("Pipeline-Schema konnte nicht vorbereitet werden: " + ex.getMessage());
        }
    }

    private static JsonObject recoverEdgeTables(Connection con) throws SQLException {
        String legacy = "smartmonitoring.datajobs_chain";
        String current = "smartmonitoring.datajobs_edges";
        try (var statement = con.createStatement()) {
            statement.execute("LOCK TABLE " + current + ", " + legacy + " IN SHARE ROW EXCLUSIVE MODE");
            try (var rows = statement.executeQuery("""
                    SELECT (SELECT count(*) FROM smartmonitoring.datajobs_chain) AS legacy_count,
                           (SELECT count(*) FROM smartmonitoring.datajobs_edges) AS current_count,
                           NOT EXISTS (
                               SELECT 1 FROM smartmonitoring.datajobs_chain old
                               LEFT JOIN smartmonitoring.datajobs_edges edge USING (id)
                               WHERE edge.id IS NULL OR NOT (to_jsonb(edge) @> (to_jsonb(old) - 'chainid'))
                                  OR (to_jsonb(old)->>'chainid' IS NOT NULL
                                      AND (to_jsonb(old)->>'chainid') IS DISTINCT FROM (to_jsonb(edge)->>'chainid'))
                           ) AS current_covers_legacy
                    """)) {
                rows.next();
                long legacyCount = rows.getLong("legacy_count");
                long currentCount = rows.getLong("current_count");
                // Keep a complete copy. Otherwise resume from the original legacy edges.
                String archiveTable = rows.getBoolean("current_covers_legacy") ? "datajobs_chain" : "datajobs_edges";
                String archiveBase = archiveTable + "_before_pipeline_migration";
                String archiveName = archiveBase;
                try (var check = con.prepareStatement("SELECT to_regclass(?) IS NULL")) {
                    for (int suffix = 2; ; suffix++) {
                        check.setString(1, qualifiedTable("smartmonitoring", archiveName));
                        try (var archive = check.executeQuery()) {
                            archive.next();
                            if (archive.getBoolean(1)) {
                                break;
                            }
                        }
                        archiveName = archiveBase + "_" + suffix;
                    }
                }
                statement.execute("ALTER TABLE " + qualifiedTable("smartmonitoring", archiveTable)
                        + " RENAME TO " + archiveName);
                return Json.createObjectBuilder().add("archivedTable", archiveTable).add("archiveName", archiveName)
                        .add("legacyCount", legacyCount).add("currentCount", currentCount).build();
            }
        }
    }

    /** Serializes legacy conversion with other conversions and writes to the source tables. */
    public void lockPipelineMigration(String storage, String collection) throws SmartDataAccessorException {
        String tables = qualifiedTable(storage, collection + "_pipelines") + ", "
                + qualifiedTable(storage, collection + "_edges") + ", " + qualifiedTable(storage, collection);
        try (Connection con = getConnection()) {
            if (con == null || con.getAutoCommit()) {
                throw new SmartDataAccessorException("Pipeline migration requires a JDBC transaction.");
            }
            try (PreparedStatement stmt = con.prepareStatement("LOCK TABLE " + tables + " IN SHARE ROW EXCLUSIVE MODE")) {
                stmt.execute();
            }
        } catch (SQLException ex) {
            throw new SmartDataAccessorException("Could not lock tables for pipeline migration: " + ex.getMessage());
        }
    }

    /** Reserves explicitly assigned legacy and preset IDs before normal inserts resume. */
    public void advancePipelineSequence(String storage, String table, long maxId) throws SmartDataAccessorException {
        String sql = "SELECT setval(seq, greatest(nextval(seq), ?)) "
                + "FROM (SELECT pg_get_serial_sequence(?, 'id')::regclass AS seq) AS pipeline_sequence "
                + "WHERE seq IS NOT NULL";
        try (Connection con = getConnection();
                PreparedStatement stmt = con.prepareStatement(sql)) {
            stmt.setLong(1, maxId);
            stmt.setString(2, qualifiedTable(storage, table));
            stmt.execute();
        } catch (SQLException ex) {
            throw new SmartDataAccessorException("Could not advance the pipeline ID sequence: " + ex.getMessage());
        }
    }

    /** Fetch only the most recent independent execution per job, including legacy rows without a chain ID. */
    public Map<Long, JsonObject> latestStandaloneLogs(String storage, String collection, List<JsonObject> jobs)
            throws SmartDataAccessorException {
        Map<Long, JsonObject> logs = new LinkedHashMap<>();
        String table = collection + "_log";
        try (Connection con = getConnection()) {
            if (con != null) {
                String sql = "SELECT DISTINCT ON (datajob_id) * FROM " + qualifiedTable(storage, table)
                        + " WHERE chainid IS NULL ORDER BY datajob_id, ts DESC, id DESC";
                try (PreparedStatement query = con.prepareStatement(sql); ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        logs.put(rows.getLong("datajob_id"), resultSetRowToJson(rows));
                    }
                }
                return logs;
            }
        } catch (SQLException ex) {
            throw new SmartDataAccessorException("Could not read the latest standalone logs: " + ex.getLocalizedMessage());
        }

        for (JsonObject job : jobs) {
            long id = job.getJsonNumber("id").longValue();
            JsonArray rows = fetchDataViaRest(storage, table, null, "datajob_id,eq," + id + ";chainid,is",
                    null, null, null, "ts,DESC", 1L, Json.createObjectBuilder());
            if (!rows.isEmpty()) {
                logs.put(id, rows.getJsonObject(0));
            }
        }
        return logs;
    }

    /** Writes the action result and the run metadata to the configured schema. */
    public void saveRunLog(String storage, String collection, JsonObject result, RunRecord run, boolean haserror, boolean wastimeout) throws SmartDataAccessorException {
        de.ngi.logging.Logger.log("saveRunLog()");
        Connection con = this.getConnection();
        if (con == null) {
            de.ngi.logging.Logger.log("Could not save dataset, no connection available.");
            return;
        }
        String insertQuery = "INSERT INTO " + qualifiedTable(storage, collection + "_log") + " "
                + "(datajob_id, result, iserror, wastimeout, ts, "
                + "runid, chainrunid, parentrunid, step, runstate, "
                + "input, inputhash, errorclass, attempt, replayofrunid, "
                + "replayreason, resultvaliduntil, durationms, resultreused, inputfromrunid, chainid) "
                + "VALUES (?, ?, ?, ?, now(), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (PreparedStatement pstmt = con.prepareStatement(insertQuery)) {
            int i = 1;
            pstmt.setLong(i++, run.getJobid());
            pstmt.setString(i++, result.toString());
            pstmt.setBoolean(i++, haserror);
            pstmt.setBoolean(i++, wastimeout);
            if (run != null) {
                setObjectOrNull(pstmt, i++, run.getRunid());
                setObjectOrNull(pstmt, i++, run.getChainrunid());
                setObjectOrNull(pstmt, i++, run.getParentrunid());
                pstmt.setInt(i++, run.getStep());
                pstmt.setString(i++, run.getRunstate());
                pstmt.setString(i++, run.getInput());
                pstmt.setString(i++, run.getInputhash());
                pstmt.setString(i++, run.getErrorclass());
                pstmt.setInt(i++, run.getAttempt());
                setObjectOrNull(pstmt, i++, run.getReplayofrunid());
                pstmt.setString(i++, run.getReplayreason());
                if (run.getResultvaliduntil() != null) {
                    pstmt.setObject(i++, run.getResultvaliduntil());
                } else {
                    pstmt.setNull(i++, java.sql.Types.TIMESTAMP_WITH_TIMEZONE);
                }
                if (run.getDurationms() >= 0) {
                    pstmt.setLong(i++, run.getDurationms());
                } else {
                    pstmt.setNull(i++, java.sql.Types.BIGINT);
                }
                pstmt.setBoolean(i++, run.isResultreused());
                setObjectOrNull(pstmt, i++, run.getInputfromrunid());
                setObjectOrNull(pstmt, i++, run.getChainid());
            }
            int rowsInserted = pstmt.executeUpdate();
            if (rowsInserted > 0) {
                de.ngi.logging.Logger.log("Successfully added dataset");
            } else {
                de.ngi.logging.Logger.log("No new dataset created");
            }
        } catch (SQLException ex) {
            de.ngi.logging.Logger.log("Error saveing in database: " + ex.getLocalizedMessage());
            ex.printStackTrace();
            throw new SmartDataAccessorException("Could not create new dataset: " + ex.getLocalizedMessage());
        } finally {
            try {
                con.close();
            } catch (SQLException ex) {
                throw new SmartDataAccessorException("Could not close db connection. Possible memory leak." + ex.getLocalizedMessage());
            }
        }
    }

    /**
     * Sets a java object (e.g. UUID) on a prepared statement, or NULL when the
     * object is null.
     */
    private void setObjectOrNull(PreparedStatement pstmt, int index, Object value) throws SQLException {
        if (value != null) {
            pstmt.setObject(index, value);
        } else {
            pstmt.setNull(index, java.sql.Types.NULL);
        }
    }

    /**
     * Fetches all log rows (runs) of one chain run ordered by step ascending.
     * Used for the replay plan and for chain depth guards.
     *
     * @param storage Storage holding the log
     * @param collection Job definition collection (the log has suffix _log)
     * @param chainrunid Chain run identity
     * @return JsonArray of run records (datajobs_log rows), ordered by step
     * @throws SmartDataAccessorException
     */
    public JsonArray fetchRunsOfChain(String storage, String collection, java.util.UUID chainrunid) throws SmartDataAccessorException {
        de.ngi.logging.Logger.log("fetchRunsOfChain()");
        Connection con = this.getConnection();
        if (con == null) {
            throw new SmartDataAccessorException("Could not fetch runs: no direct database connection available.");
        }
        String sql = "SELECT * FROM " + qualifiedTable(storage, collection + "_log")
                + " WHERE chainrunid = ? ORDER BY step ASC, id ASC";
        JsonArrayBuilder runs = Json.createArrayBuilder();
        try (PreparedStatement pstmt = con.prepareStatement(sql)) {
            pstmt.setObject(1, chainrunid);
            try (ResultSet rs = pstmt.executeQuery()) {
                while (rs.next()) {
                    runs.add(this.resultSetRowToJson(rs));
                }
            }
        } catch (SQLException ex) {
            throw new SmartDataAccessorException("Could not fetch runs of chain >" + chainrunid + "<: " + ex.getLocalizedMessage());
        } finally {
            try {
                con.close();
            } catch (SQLException ex) {
                throw new SmartDataAccessorException("Could not close db connection. Possible memory leak." + ex.getLocalizedMessage());
            }
        }
        return runs.build();
    }

    /**
     * Converts the current row of a ResultSet into a JsonObject. Uses
     * getObject() plus string conversion so uuid, timestamptz and all basic
     * types serialize uniformly; null columns are omitted.
     */
    private JsonObject resultSetRowToJson(ResultSet rs) throws SQLException {
        JsonObjectBuilder row = Json.createObjectBuilder();
        java.sql.ResultSetMetaData rsmd = rs.getMetaData();
        for (int i = 1; i <= rsmd.getColumnCount(); i++) {
            String colname = rsmd.getColumnName(i);
            Object val = rs.getObject(i);
            if (val == null) {
                continue;
            }
            if (val instanceof Boolean) {
                row.add(colname, (Boolean) val);
            } else if (val instanceof Integer) {
                row.add(colname, (Integer) val);
            } else if (val instanceof Long) {
                row.add(colname, (Long) val);
            } else if (val instanceof java.sql.Timestamp) {
                row.add(colname, ((java.sql.Timestamp) val).toInstant().toString());
            } else if (val instanceof java.sql.Date) {
                row.add(colname, val.toString());
            } else {
                row.add(colname, val.toString());
            }
        }
        return row.build();
    }

    /**
     * Saves data to the SmartData API uses direct database access if
     * avaialable, otherwise it uses the specified SmartData REST-API
     *
     * @param params Parameters (storae, collection) in JsonObject
     * @param data JsonObject (single dataset) or JsonArray (multiple datasets)
     * to save
     * @param result A JsonObjectBuilder where messages can be stored
     * @throws SmartDataAccessorException
     */
    public void saveData(JsonObject params, JsonValue data, JsonObjectBuilder result) throws SmartDataAccessorException {
        // Parse parameter
        String storage;
        String collection;
        if (params == null || params.isEmpty()) {
            throw new SmartDataAccessorException("Could not parse urlParams for SmartData parameters.");
        }

        storage = params.getString("storage", "public");
        collection = params.getString("collection", null);
        if (collection == null) {
            throw new SmartDataAccessorException("No collection given within urlParms.");
        }

        this.saveData(storage, collection, data, result);
    }

    /**
     * Saves data to the SmartData API uses direct database access if
     * avaialable, otherwise it uses the specified SmartData REST-API
     *
     * @param storage Storage to save in
     * @param collection Collection to save in
     * @param data Data to save
     * @param result Result object applicable to add new result information
     * @throws SmartDataAccessorException
     */
    public void saveData(String storage, String collection, JsonValue data, JsonObjectBuilder result) throws SmartDataAccessorException {
        de.ngi.logging.Logger.log("saveJsonDataUnified()");

        // Replace placeholders
        if (collection.contains("{mac}")) {
            try {
                String mac = getLocalMacAddress().orElse("000000000000").replace(":", "");
                collection = collection.replaceAll("\\{mac\\}", Matcher.quoteReplacement(mac));
            } catch (Exception e) {
                throw new SmartDataAccessorException("Could not get MAC-Address: " + e.getMessage());
            }
        }

        // Convert single dataset to list of datasets if neccessery
        JsonArray dataArray;
        if (data instanceof JsonObject) {
            dataArray = Json.createArrayBuilder().add((JsonObject) data).build();
        } else if (data instanceof JsonArray) {
            dataArray = (JsonArray) data;
        } else {
            throw new SmartDataAccessorException("Invalid JSON datasets given.");
        }

        if (dataArray.isEmpty()) {
            throw new SmartDataAccessorException("There was no data given.");
        }

        // Get connection
        Connection con = this.getConnection();
        if (con != null) {
            result.add("storeMethod", "SmartDataAccessor/JDBC direct connection");
            try {
                // Get all columns
                Set<String> allColumns = new LinkedHashSet<>();
                for (int i = 0; i < dataArray.size(); i++) {
                    JsonObject obj = dataArray.getJsonObject(i);
                    allColumns.addAll(obj.keySet());
                }

                // Create prepared statement with all columns
                StringJoiner columnJoiner = new StringJoiner(", ");
                StringJoiner placeholderJoiner = new StringJoiner(", ");
                for (String col : allColumns) {
                    columnJoiner.add(col);
                    if (col.equals("pos")) {
                        placeholderJoiner.add("ST_GeomFromText(?)");
                    } else {
                        placeholderJoiner.add("?");
                    }
                }
                String sql = "INSERT INTO " + storage + "." + collection + " (" + columnJoiner + ") VALUES (" + placeholderJoiner + ")";
                PreparedStatement stmt = con.prepareStatement(sql);
//                System.out.println("TEST sql: " + sql);

                for (int i = 0; i < dataArray.size(); i++) {
                    JsonObject obj = dataArray.getJsonObject(i);
                    int paramIndex = 1;
                    for (String col : allColumns) {
                        if (obj.containsKey(col)) {
                            JsonValue val = obj.getOrDefault(col, JsonValue.NULL);

                            if (val.getValueType() == JsonValue.ValueType.NULL) {
                                stmt.setNull(paramIndex, java.sql.Types.NULL);
                                continue;
                            }

                            switch (val.getValueType()) {
                                case STRING:
                                    String str = ((JsonString) val).getString();
                                    if (str.startsWith("POINT(")) {
                                        stmt.setString(paramIndex, str);
                                        break;
                                    }

                                    Timestamp ts = DateTimeParser.parseTimestamp(str);
                                    if (ts != null) {
                                        stmt.setTimestamp(paramIndex, ts);
                                        break;
                                    }

                                    stmt.setString(paramIndex, str);
                                    break;
                                case NUMBER:
                                    stmt.setObject(paramIndex, ((JsonNumber) val).numberValue());
                                    break;

                                case TRUE:
                                    stmt.setBoolean(paramIndex, true);
                                    break;

                                case FALSE:
                                    stmt.setBoolean(paramIndex, false);
                                    break;

                                default:
                                    stmt.setObject(paramIndex, val.toString()); // z. B. verschachteltes JSON
                            }
                        } else {
                            stmt.setObject(paramIndex, null);
                        }
                        paramIndex++;
                    }
                    stmt.addBatch();
                }
                stmt.executeBatch();
                stmt.close();
            } catch (SQLException ex) {
                throw new SmartDataAccessorException("Error on insert " + ex.getMessage());
            } finally {
                try {
                    con.close();
                } catch (SQLException ex) {
                    throw new SmartDataAccessorException("Connection could not be closed: " + ex.getMessage());
                }
            }
        } else {
            result.add("storeMethod", "SmartDataAccessor/REST-API connection");
            // Use SmartData REST-API if no local connection is available
            throw new UnsupportedOperationException("save data over SmartData REST-API is currently not implemented.");
        }
    }

    /**
     * Updated data to the database
     *
     * @param collection Collection to write in
     * @param storage Storage to write in
     * @param dataSet Dataset to use for update (only containing updateable
     * attributes and id)
     * @throws SmartDataAccessorException
     */
    public void updateData(String collection, String storage, JsonObject dataSet) throws SmartDataAccessorException {
        de.ngi.logging.Logger.log();
        Connection con = this.getConnection();
        if (con != null) {
            StringBuilder updateQuery = new StringBuilder("UPDATE " + storage + "." + collection + " SET ");
            List<Object> values = new ArrayList<>();

            int index = 0;
            for (Map.Entry<String, JsonValue> curEntry : dataSet.entrySet()) {
                String column = curEntry.getKey();
                if (column.equals("id")) {
                    continue;
                }
                JsonValue value = curEntry.getValue();
                if (index > 0) {
                    updateQuery.append(", ");
                }
                updateQuery.append(column).append(" = ?");
                values.add(convertJsonValue(value)); // Umwandlung von JsonValue zu Java-Wert (z. B. String, Boolean, etc.)

                index++;
            }
            updateQuery.append(" WHERE id = ?");
            long setId = dataSet.getJsonNumber("id").longValue();

            String query = updateQuery.toString();

            try {
                PreparedStatement preparedStatement = con.prepareStatement(query);

                // Add data
                for (int i = 0; i < values.size(); i++) {
                    preparedStatement.setObject(i + 1, values.get(i));
                }
                // Set id
                preparedStatement.setObject(values.size() + 1, setId);

                int rowsInserted = preparedStatement.executeUpdate();
                if (rowsInserted > 0) {
                    de.ngi.logging.Logger.log("Succsessfull added dataset");
                } else {
                    de.ngi.logging.Logger.log("No new dataset created");
                }
            } catch (SQLException ex) {
                de.ngi.logging.Logger.log("Error saveing in database: " + ex.getLocalizedMessage());
                ex.printStackTrace();
                throw new SmartDataAccessorException("Could not create new dataset: " + ex.getLocalizedMessage());
            } finally {
                try {
                    con.close();
                } catch (SQLException ex) {
                    throw new SmartDataAccessorException("Could not close db connection. Possible memory leak." + ex.getLocalizedMessage());
                }
            }
        } else {
            throw new UnsupportedOperationException("Not implemented yet");
        }
    }

    /**
     * Deletes data from the SmartData source, either using a direct database
     * connection if available, or via the SmartData REST API otherwise.
     *
     * @param storage The storage (schema) name in the database or SmartData API
     * @param collection The collection (table) name from which to delete data
     * @param filter Optional additional filter conditions as a string (e.g.,
     * "synced,eq,true")
     * @param dateAttr Optional date attribute used for filtering records by
     * date
     * @param olderThanDays Optional number of days to delete records older than
     * the cutoff date
     * @param start Optional start date for date range filtering
     * @param end Optional end date for date range filtering
     * @param result JsonObjectBuilder used to store messages and metadata about
     * the deletion
     * @return JsonObject containing deletion results, including "deletedCount"
     * and "success" status
     * @throws SmartDataAccessorException If any error occurs during deletion or
     * connection issues
     */
    public JsonObject deleteData(
            String storage,
            String collection,
            String filter,
            String dateAttr,
            Integer olderThanDays,
            LocalDateTime start,
            LocalDateTime end,
            JsonObjectBuilder result
    ) throws SmartDataAccessorException {

        de.ngi.logging.Logger.log("deleteData()");

        JsonObjectBuilder deleteResult = Json.createObjectBuilder();

        // Validate collection parameter
        if (collection == null || collection.isEmpty()) {
            throw new SmartDataAccessorException("No collection given.");
        }

        // Set default storage if null
        if (storage == null || storage.isEmpty()) {
            storage = "public";
        }

        // Replace {mac} placeholder in collection name
        if (collection.contains("{mac}")) {
            try {
                String mac = getLocalMacAddress().orElse("000000000000").replace(":", "");
                collection = collection.replaceAll("\\{mac\\}", Matcher.quoteReplacement(mac));
            } catch (Exception e) {
                throw new SmartDataAccessorException("Could not get MAC-Address: " + e.getMessage());
            }
        }

        // Try to get a local DB connection
        Connection con = this.getConnection();

        if (con != null) {
            result.add("deleteMethod", "SmartDataAccessor/JDBC");

            try {
                // Build DELETE SQL statement
                String sql = "DELETE FROM \"" + storage + "\".\"" + collection + "\"";
                List<String> conditions = new ArrayList<>();

                // Add condition for olderThanDays
                if (olderThanDays != null && dateAttr != null) {
                    LocalDate cutoffDate = LocalDate.now().minusDays(olderThanDays);
                    conditions.add("\"" + dateAttr + "\"::date < '" + cutoffDate + "'");
                    deleteResult.add("cutoffDate", cutoffDate.toString());
                } else if (dateAttr != null && start != null && end != null) {
                    conditions.add("\"" + dateAttr + "\"::date >= '" + start.toLocalDate() + "'");
                    conditions.add("\"" + dateAttr + "\"::date <= '" + end.toLocalDate() + "'");
                }

                // Add additional filter condition
                if (filter != null && !filter.isEmpty()) {
                    conditions.add(buildFilterCondition(filter));
                }

                // Safety check: refuse to delete all rows if no condition
                if (conditions.isEmpty()) {
                    throw new SmartDataAccessorException("No deletion conditions specified. Refusing to delete all data.");
                }

                // Append WHERE clause to SQL
                sql += " WHERE " + String.join(" AND ", conditions);
                deleteResult.add("sql", sql);
        
                // Execute deletion
                PreparedStatement stmt = con.prepareStatement(sql);
                int deletedRows = stmt.executeUpdate();
                stmt.close();

                deleteResult.add("deletedCount", deletedRows);
                deleteResult.add("success", true);

                de.ngi.logging.Logger.log("Successfully deleted " + deletedRows + " rows from " + collection);

                return deleteResult.build();

            } catch (SQLException ex) {
                ex.printStackTrace();
                throw new SmartDataAccessorException("Could not delete data from >" + collection + "<. SQL error: " + ex.getLocalizedMessage());
            } finally {
                try {
                    con.close();
                } catch (SQLException ex) {
                    throw new SmartDataAccessorException("Could not close db connection. Possible memory leak: " + ex.getLocalizedMessage());
                }
            }
        } else {
            result.add("deleteMethod", "SmartDataAccessor/REST-API connection");

            // Build REST API target
            WebTarget webTarget = WebTargetCreator.createWebTarget(
                    smartdataurl + "/smartdata", "records")
                    .path(collection)
                    .queryParam("storage", storage);

            // Add filter query param
            if (filter != null) {
                webTarget = webTarget.queryParam("filter", filter);
            }

            // Add date filter for olderThanDays
            if (olderThanDays != null && dateAttr != null) {
                LocalDate cutoffDate = LocalDate.now().minusDays(olderThanDays);
                webTarget = webTarget.queryParam("filter", dateAttr + ",lt," + cutoffDate);
                deleteResult.add("cutoffDate", cutoffDate.toString());
            } else if (dateAttr != null && start != null && end != null) {
                webTarget = webTarget.queryParam("filter", dateAttr + ",gte," + start.toLocalDate());
                webTarget = webTarget.queryParam("filter", dateAttr + ",lte," + end.toLocalDate());
            }

            this.smartdataRequest = webTarget.getUri().toString();

            // Send DELETE request via REST API
            Response response = webTarget.request(MediaType.APPLICATION_JSON).delete();
            String responseText = response.readEntity(String.class);

            if (Response.Status.OK.getStatusCode() == response.getStatus()
                    || Response.Status.NO_CONTENT.getStatusCode() == response.getStatus()) {

                // Parse returned deleted count if available
                if (responseText != null && !responseText.isEmpty()) {
                    JsonParser parser = Json.createParser(new StringReader(responseText));
                    parser.next();
                    JsonObject responseObj = parser.getObject();
                    deleteResult.add("deletedCount", responseObj.getInt("deleted", 0));
                }

                deleteResult.add("success", true);
                return deleteResult.build();

            } else if (response.getStatus() == 404) {
                throw new SmartDataAccessorException("Target >" + webTarget.getUri() + "< was not found.");
            } else {
                throw new SmartDataAccessorException("Could not delete from >" + webTarget.getUri() + "< returned status: "
                        + response.getStatus() + " - " + responseText);
            }
        }
    }

    private Object convertJsonValue(JsonValue jsonValue) {
        switch (jsonValue.getValueType()) {
            case STRING:
                String strValue = ((JsonString) jsonValue).getString();

                // Versuch, das Format ISO 8601 automatisch zu erkennen
                try {
                    Instant instant = Instant.parse(strValue); // z. B. "2025-07-04T07:45:00Z"
                    return Timestamp.from(instant); // korrekt für PostgreSQL
                } catch (DateTimeParseException e) {
                    // Kein gültiger Timestamp – bleibt String
                    return strValue;
                }
            case NUMBER:
                JsonNumber num = (JsonNumber) jsonValue;
                // Ganzzahl oder Fließkommazahl je nach Inhalt
                return num.isIntegral() ? num.longValue() : num.doubleValue();
            case TRUE:
                return true;
            case FALSE:
                return false;
            case NULL:
                return null;
            default:
                throw new IllegalArgumentException("Unsupported JSON type: " + jsonValue.getValueType());
        }
    }

    private String buildFilterCondition(String filter) throws SmartDataAccessorException {
        StringBuilder condition = new StringBuilder();
        String[] filters = filter.split(";"); // mehrere Filter durch Semikolon getrennt

        for (String f : filters) {
            String[] parts = f.split(",");
            if (parts.length != 3) {
                throw new SmartDataAccessorException("Invalid filter format: " + f);
            }

            String column = parts[0].trim();
            String operator = parts[1].trim().toLowerCase();
            String value = parts[2].trim();

            String sqlOperator;
            switch (operator) {
                case "gt":
                    sqlOperator = ">";
                    break;
                case "lt":
                    sqlOperator = "<";
                    break;
                case "eq":
                    sqlOperator = "=";
                    break;
                case "neq":
                    sqlOperator = "!=";
                    break;
                case "ge":
                    sqlOperator = ">=";
                    break;
                case "le":
                    sqlOperator = "<=";
                    break;
                // Erweiterbar: z.B. "like", "in", "neq", etc.
                default:
                    throw new SmartDataAccessorException("Unsupported filter operator: " + operator);
            }

            // Wert in einfache Anführungszeichen setzen, falls es sich um einen String handelt
            if (!isNumeric(value)) {
                value = "'" + value.replace("'", "''") + "'";
            }

            if (condition.length() > 0) {
                condition.append(" AND ");
            }
            condition.append(column).append(" ").append(sqlOperator).append(" ").append(value);
        }

        return condition.toString();
    }

    private boolean isNumeric(String str) {
        try {
            Double.parseDouble(str);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private static Optional<String> getLocalMacAddress() {
        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces.hasMoreElements()) {
                NetworkInterface ni = ifaces.nextElement();
                if (ni.isLoopback() || !ni.isUp()) {
                    continue;
                }

                byte[] mac = ni.getHardwareAddress();
                if (mac == null || mac.length == 0) {
                    continue;
                }

                StringBuilder sb = new StringBuilder();
                for (byte b : mac) {
                    sb.append(String.format("%02x", b));
                }
                return Optional.of(sb.toString());
            }
        } catch (Exception e) {
            Logger.addMessage(new Message("Error MAC: " + e.getLocalizedMessage(), MessageLevel.ERROR));
        }
        return Optional.empty();
    }
}
