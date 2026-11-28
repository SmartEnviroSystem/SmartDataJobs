package de.smartdata.jobs.pipelines;

import de.smartdata.jobs.data.SmartDataAccessor;
import jakarta.json.Json;
import jakarta.json.JsonValue;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;

public class PipelineStore {
    private static final String FIND_DEFINITION = "SELECT definition FROM smartmonitoring.datapipelines WHERE id = ?";

    public Optional<JsonValue> load(long id) throws SQLException {
        try (Connection connection = openConnection();
             PreparedStatement statement = connection.prepareStatement(FIND_DEFINITION)) {
            statement.setLong(1, id);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    return Optional.empty();
                }
                return Optional.of(readDefinition(rows.getString("definition")));
            }
        }
    }

    private static Connection openConnection() throws SQLException {
        Connection connection = new SmartDataAccessor("SmartData").getConnection();
        if (connection == null) {
            throw new SQLException("SmartData connection pool unavailable");
        }
        return connection;
    }

    private static JsonValue readDefinition(String json) {
        // Legacy rows can exist before a graph has been assigned to them.
        if (json == null) {
            return JsonValue.NULL;
        }
        try (var reader = Json.createReader(new StringReader(json))) {
            return reader.readValue();
        }
    }
}
