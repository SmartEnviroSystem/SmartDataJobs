package de.smartdata.jobs.actions;

import de.smartdata.jobs.data.SmartDataAccessor;
import de.smartdata.jobs.data.SmartDataAccessorException;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;

/**
 * Deletes synchronized data older than a configured number of days
 * using SmartDataAccessor.deleteData().
 */
public class DeleteDataAction extends Action {

    private String smartdataurl;
    private String storage;
    private String collection;
    private int days;
    private String filter;
    private boolean useIsolatedTable;

    private static final String DATE_ATTRIBUTE = "ts";

    @Override
    public JsonArray getParamsDescription() {
        return Json.createArrayBuilder()
                .add(Json.createObjectBuilder()
                        .add("name", "smartdataurl")
                        .add("type", "url")
                        .add("optional", false))
                .add(Json.createObjectBuilder()
                        .add("name", "storage")
                        .add("type", "storage")
                        .add("optional", false))
                .add(Json.createObjectBuilder()
                        .add("name", "collection")
                        .add("effect", "delete")
                        .add("reversible", true)
                        .add("type", "collection")
                        .add("optional", false))
                .add(Json.createObjectBuilder()
                        .add("name", "days")
                        .add("type", "int")
                        .add("optional", false))
                 .add(Json.createObjectBuilder()
                        .add("name", "filter")
                        .add("type", "string")
                        .add("optional", false))
                 .add(Json.createObjectBuilder()
                        .add("name", "useIsolatedTable")
                        .add("type", "bool")
                        .add("description", "If true, deletes from the predecessor job's isolated table (from prejobinfo.result.isolatedCollection).")
                        .add("optional", true))
                .build();
    }

    @Override
    public void setParams(JsonObject params) throws ActionConfigurationException {
        smartdataurl = params.getString("smartdataurl", null);
        storage = params.getString("storage", null);
        collection = params.getString("collection", null);
        days = params.getInt("days", -1);
        filter = params.getString("filter", null);
        useIsolatedTable = params.getBoolean("useIsolatedTable", false);

        if (smartdataurl == null || storage == null || (!useIsolatedTable && collection == null) || days <= 0 || filter == null) {
            throw new ActionConfigurationException("Missing or invalid parameters for DeleteDataAction");
        }
    }

    @Override
    public JsonObject call() {
        JsonObjectBuilder result = Json.createObjectBuilder();

        try {
            SmartDataAccessor accessor = new SmartDataAccessor(smartdataurl);
            String targetCollection;
            String targetStorage = storage;
            boolean isolated = false;
            if (useIsolatedTable) {
                targetCollection = preJobIsolatedCollection();
                if (targetCollection == null) {
                    result.add("state", "failed");
                    result.add("statemsg", "useIsolatedTable is enabled, but predecessor did not produce an isolated table.");
                    return result.build();
                }
                isolated = true;
            } else if (isIsolatedTables()) {
                targetCollection = resolveIsolatedCollection(collection);
                isolated = true;
            } else {
                targetCollection = collection;
            }

            result.add("storage", targetStorage);
            result.add("collection", targetCollection);
            if (isolated) {
                result.add("isolatedCollection", targetCollection);
            }

            JsonObject deleteResult = accessor.deleteData(
                    targetStorage,
                    targetCollection,
                    filter,
                    DATE_ATTRIBUTE,
                    days,
                    null,
                    null,
                    result
            );

            result.add("state", "finished");
            result.add("deleteResult", deleteResult);

        } catch (SmartDataAccessorException e) {
            result.add("state", "failed");
            result.add("statemsg", e.getMessage());
        } catch (Exception e) {
            result.add("state", "failed");
            result.add("statemsg", "Unexpected error: " + e.getMessage());
        }

        return result.build();
    }
}
