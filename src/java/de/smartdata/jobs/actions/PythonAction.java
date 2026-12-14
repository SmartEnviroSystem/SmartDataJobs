package de.smartdata.jobs.actions;

import de.smartdata.Remote.RemotePythonExecutor;
import de.smartdata.jobs.config.Configuration;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonReader;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.io.StringReader;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.file.NoSuchFileException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/** Executes a registered Python script with a SmartData query reference. */
public class PythonAction extends Action {

    public static final String NAME = "PythonAction";

    private String scriptId;
    private int scriptVersion;
    private String scriptPath;
    private String smartdataurl;
    private String storage;
    private String collection;
    private String outputStorage;
    private String outputCollection;
    private String filter;
    private String includes;
    private String dateattr;
    private String start;
    private String end;
    private String order;
    private Long size;
    private JsonObject scriptParams = Json.createObjectBuilder().build();
    private long timeoutSeconds = 300;

    @Override
    public JsonArray getParamsDescription() {
        return Json.createArrayBuilder()
                .add(param("scriptPath", "string", "Relativer Pfad einer registrierten .py-Datei; alternativ scriptId und scriptVersion.", true))
                .add(param("scriptId", "string", "Skript-ID für eine Datei im Format <scriptId>_v<scriptVersion>.py.", true))
                .add(param("scriptVersion", "int", "Positive Skriptversion, zusammen mit scriptId.", true))
                .add(param("smartdataurl", "url", "Vollständige URL der öffentlichen SmartData-Instanz.", false))
                .add(param("storage", "storage", "SmartData-Storage; Standard ist public.", true))
                .add(param("collection", "collection", "Collection, aus der das Skript Daten abruft.", false))
                .add(param("outputStorage", "storage", "Storage, in den das Skript seine Ergebnis-Records schreibt.", false))
                .add(param("outputCollection", "collection", "Collection, in die das Skript seine Ergebnis-Records schreibt.", false))
                .add(param("filter", "string", "Optionale SmartData-Filter, mit Semikolon getrennt.", true))
                .add(param("includes", "string", "Optionale, kommaseparierte Liste der zurückzugebenden Attribute.", true))
                .add(param("dateattr", "string", "Zeitstempelattribut für start/end.", true))
                .add(param("start", "string", "Optionaler Startzeitpunkt für die SmartData-Abfrage.", true))
                .add(param("end", "string", "Optionaler Endzeitpunkt für die SmartData-Abfrage.", true))
                .add(param("order", "string", "Optionale SmartData-Sortierung.", true))
                .add(param("size", "int", "Maximale Anzahl Datensätze; SmartData-Standard ist 100.", true))
                .add(param("parameters", "json", "Fachliche Skriptparameter; wird als Prozesskonfiguration bereitgestellt.", true))
                .add(param("timeoutSeconds", "int", "Maximale Ausführungszeit in Sekunden; Standard ist 300.", true))
                .build();
    }

    private static JsonObject param(String name, String type, String description, boolean optional) {
        return Json.createObjectBuilder().add("name", name).add("type", type)
                .add("description", description).add("optional", optional).build();
    }

    @Override
    public void setParams(JsonObject params) throws ActionConfigurationException {
        if (params == null) {
            throw new ActionConfigurationException("Python-Parameter fehlen.");
        }
        String path;
        String id = null;
        int version = 0;
        if (params.containsKey("scriptPath")) {
            if (params.containsKey("scriptId") || params.containsKey("scriptVersion")) {
                throw new ActionConfigurationException("Nur scriptPath oder scriptId mit scriptVersion angeben.");
            }
            if (!(params.get("scriptPath") instanceof JsonString file)
                    || !RemotePythonExecutor.isScriptPath(file.getString())) {
                throw new ActionConfigurationException("scriptPath muss ein relativer Pfad zu einer .py-Datei sein.");
            }
            path = file.getString();
        } else {
            if (!(params.get("scriptId") instanceof JsonString legacyId)
                    || !legacyId.getString().matches("[A-Za-z0-9_-]{1,100}")) {
                throw new ActionConfigurationException("scriptPath oder gültige scriptId mit scriptVersion angeben.");
            }
            id = legacyId.getString();
            version = integerParam(params, "scriptVersion");
            if (version < 1) {
                throw new ActionConfigurationException("scriptVersion muss positiv sein.");
            }
            path = id + "_v" + version + ".py";
        }

        String api = params.getString("smartdataurl", null);
        String collectionName = params.getString("collection", null);
        if (api == null || !isHttpUrl(api)) {
            throw new ActionConfigurationException("smartdataurl muss eine vollständige HTTP- oder HTTPS-URL sein.");
        }
        if (collectionName == null || !collectionName.matches("[A-Za-z0-9_.-]{1,128}")) {
            throw new ActionConfigurationException("collection fehlt oder enthält ungültige Zeichen.");
        }
        String outputStorageName = params.getString("outputStorage", null);
        String outputCollectionName = params.getString("outputCollection", null);
        if (outputStorageName == null || !outputStorageName.matches("[A-Za-z0-9_.-]{1,128}")) {
            throw new ActionConfigurationException("outputStorage fehlt oder enthält ungültige Zeichen.");
        }
        if (outputCollectionName == null || !outputCollectionName.matches("[A-Za-z0-9_.-]{1,128}")) {
            throw new ActionConfigurationException("outputCollection fehlt oder enthält ungültige Zeichen.");
        }
        if (params.containsKey("storage") && params.getString("storage").isBlank()) {
            throw new ActionConfigurationException("storage darf nicht leer sein.");
        }
        if ((params.containsKey("start") || params.containsKey("end"))
                && params.getString("dateattr", null) == null) {
            throw new ActionConfigurationException("dateattr ist erforderlich, wenn start oder end gesetzt sind.");
        }

        int timeout = params.containsKey("timeoutSeconds") ? integerParam(params, "timeoutSeconds") : 300;
        if (timeout < 1 || timeout > 3600) {
            throw new ActionConfigurationException("timeoutSeconds muss zwischen 1 und 3600 liegen.");
        }
        JsonValue parameters = params.get("parameters");
        if (parameters != null && !(parameters instanceof JsonObject)) {
            throw new ActionConfigurationException("parameters muss ein JSON-Objekt sein.");
        }
        Long requestedSize = null;
        if (params.containsKey("size")) {
            int parsedSize = integerParam(params, "size");
            if (parsedSize < 1) {
                throw new ActionConfigurationException("size muss positiv sein.");
            }
            requestedSize = (long) parsedSize;
        }

        scriptPath = path;
        scriptId = id;
        scriptVersion = version;
        smartdataurl = stripTrailingSlash(api);
        storage = params.getString("storage", "public");
        collection = collectionName;
        outputStorage = outputStorageName;
        outputCollection = outputCollectionName;
        filter = params.getString("filter", null);
        includes = params.getString("includes", null);
        dateattr = params.getString("dateattr", null);
        start = params.getString("start", null);
        end = params.getString("end", null);
        order = params.getString("order", null);
        size = requestedSize;
        timeoutSeconds = timeout;
        scriptParams = parameters == null ? JsonValue.EMPTY_JSON_OBJECT : parameters.asJsonObject();
    }

    private static boolean isHttpUrl(String value) {
        try {
            URI uri = URI.create(value);
            return ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                    && uri.getHost() != null && uri.getUserInfo() == null;
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }

    private static String stripTrailingSlash(String value) {
        int end = value.length();
        while (end > 0 && value.charAt(end - 1) == '/') {
            end--;
        }
        return value.substring(0, end);
    }

    private static int integerParam(JsonObject params, String key) throws ActionConfigurationException {
        if (params.get(key) instanceof JsonNumber number) {
            try {
                return number.intValueExact();
            } catch (ArithmeticException ex) {
                throw new ActionConfigurationException(key + " muss eine ganze 32-Bit-Zahl sein.");
            }
        }
        throw new ActionConfigurationException(key + " fehlt oder ist keine Zahl.");
    }

    @Override
    public JsonObject call() {
        long startedAt = System.nanoTime();
        JsonObjectBuilder result = scriptReference();
        try {
            if (inPipeline()) {
                var chain = getRun().getChainRun();
                chain.registerSource(storage, collection);
                if (extractPreJobResult() instanceof JsonObject previous
                        && previous.get("outputRef") instanceof JsonObject ref) {
                    chain.registerSource(ref.getString("storage"), ref.getString("collection"));
                }
                if (chain.isSource(outputStorage, outputCollection)) {
                    return failed(result, "SOURCE_AS_TARGET",
                            new SmartDataTable(outputStorage, outputCollection).sourceConflictMessage(), startedAt);
                }
            }
            Configuration config = new Configuration("SmartDataJobs");
            RemotePythonExecutor executor = new RemotePythonExecutor(
                    required(config, "python.ssh.user"),
                    required(config, "python.ssh.password"),
                    required(config, "python.ssh.host"),
                    Integer.parseInt(valueOr(config, "python.ssh.port", "22")),
                    required(config, "python.ssh.python"),
                    required(config, "python.ssh.remoteWorkdir"));
            String appToken = required(config, "smartdata.apptoken");
            Map<String, String> environment = processEnvironment(appToken);
            JsonObject remoteResult = executor.execute(scriptPath, environment, timeoutSeconds);
            if (!"finished".equals(remoteResult.getString("state", "failed"))) {
                remoteResult.forEach((key, value) -> {
                    if (!"stdout".equals(key)) result.add(key, value);
                });
                result.add("durationMs", elapsedMillis(startedAt));
                return result.build();
            }
            JsonObject outputRef = parseOutputReference(remoteResult.getString("stdout", ""));
            result.add("outputRef", outputRef);
            result.add("state", "finished");
            result.add("exitCode", remoteResult.getInt("exitCode", 0));
            result.add("durationMs", elapsedMillis(startedAt));
            return result.build();
        } catch (NoSuchFileException ex) {
            return failed(result, "SCRIPT_NOT_FOUND", "Skript im Verzeichnis des Python-Hosts nicht gefunden.", startedAt);
        } catch (TimeoutException | SocketTimeoutException ex) {
            return result.add("state", "timeout").add("statemsg", "Python script timeout")
                    .add("error", Json.createObjectBuilder().add("code", "SCRIPT_TIMEOUT")
                            .add("message", "Python-Skript hat das Zeitlimit überschritten."))
                    .add("durationMs", elapsedMillis(startedAt)).build();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return failed(result, "EXECUTION_INTERRUPTED", "Python-Ausführung wurde unterbrochen.", startedAt);
        } catch (Exception ex) {
            // Exception messages may contain remote command or process data; keep secrets and payloads out of logs.
            return failed(result, "REMOTE_EXECUTION_FAILED", "Python execution or output reference was invalid.", startedAt);
        }
    }

    private Map<String, String> processEnvironment(String appToken) {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("SMARTDATA_URL", smartdataurl);
        env.put("SMARTDATA_STORAGE", storage);
        env.put("SMARTDATA_COLLECTION", collection);
        env.put("SMARTDATA_OUTPUT_STORAGE", outputStorage);
        env.put("SMARTDATA_OUTPUT_COLLECTION", outputCollection);
        env.put("SMARTDATA_APPTOKEN", appToken);
        env.put("SMARTDATA_PARAMETERS", scriptParams.toString());
        JsonObject previousResult = getPreJobsInfo() == null
                ? null : getPreJobsInfo().getJsonObject("result");
        if (previousResult != null && previousResult.get("outputRef") instanceof JsonObject previousOutputRef) {
            env.put("SMARTDATA_INPUT_REF", previousOutputRef.toString());
        }
        if (filter != null) env.put("SMARTDATA_FILTER", filter);
        if (includes != null) env.put("SMARTDATA_INCLUDES", includes);
        if (dateattr != null) env.put("SMARTDATA_DATEATTR", dateattr);
        if (start != null) env.put("SMARTDATA_START", start);
        if (end != null) env.put("SMARTDATA_END", end);
        if (order != null) env.put("SMARTDATA_ORDER", order);
        if (size != null) env.put("SMARTDATA_SIZE", size.toString());
        return env;
    }

    private JsonObject parseOutputReference(String stdout) {
        try (JsonReader reader = Json.createReader(new StringReader(stdout.trim()))) {
            JsonObject reference = reader.readObject();
            if (!outputStorage.equals(reference.getString("storage", null))
                    || !outputCollection.equals(reference.getString("collection", null))) {
                throw new IllegalArgumentException("Python output reference does not match the configured output target.");
            }
            JsonArray ids = reference.getJsonArray("ids");
            if (ids == null || ids.isEmpty()) {
                throw new IllegalArgumentException("Python output reference must contain at least one SmartData id.");
            }
            for (JsonValue id : ids) {
                if (!(id instanceof JsonNumber number) || exactPositiveId(number) < 1) {
                    throw new IllegalArgumentException("Python output reference contains an invalid SmartData id.");
                }
            }
            return Json.createObjectBuilder()
                    .add("storage", outputStorage)
                    .add("collection", outputCollection)
                    .add("ids", ids)
                    .build();
        }
    }

    private static long exactPositiveId(JsonNumber number) {
        try {
            return number.longValueExact();
        } catch (ArithmeticException ex) {
            return -1;
        }
    }

    private JsonObjectBuilder scriptReference() {
        if (scriptId != null) {
            return Json.createObjectBuilder().add("scriptId", scriptId).add("scriptVersion", scriptVersion);
        }
        return Json.createObjectBuilder().add("scriptPath", scriptPath == null ? "" : scriptPath);
    }

    private static JsonObject failed(JsonObjectBuilder result, String code, String message, long startedAt) {
        return result.add("state", "failed")
                .add("statemsg", message == null ? code : message)
                .add("error", Json.createObjectBuilder().add("code", code)
                        .add("message", message == null ? code : message))
                .add("durationMs", elapsedMillis(startedAt)).build();
    }

    private static long elapsedMillis(long startedAt) {
        return java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
    }

    private static String required(Configuration config, String key) {
        String value = config.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Fehlende Konfiguration: " + key);
        }
        return value;
    }

    private static String valueOr(Configuration config, String key, String fallback) {
        String value = config.getProperty(key);
        return value == null || value.isBlank() ? fallback : value;
    }
}
