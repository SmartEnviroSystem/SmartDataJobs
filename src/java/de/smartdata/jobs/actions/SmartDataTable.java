package de.smartdata.jobs.actions;

import jakarta.json.JsonObject;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Table identity for SmartData parameters and the equivalent records endpoint. */
record SmartDataTable(String storage, String collection) {
    private static final Pattern RECORDS = Pattern.compile("(?i)/smartdata/records/([^/]+)(?:/.*)?$");

    String sourceConflictMessage() {
        return "Schreiben in die Quelltabelle „" + storage + "." + collection
                + "“ wurde blockiert. Wähle eine andere Zieltabelle.";
    }

    static SmartDataTable from(JsonObject params) {
        return new SmartDataTable(params.getString("storage", "public"), params.getString("collection"));
    }

    static SmartDataTable fromUrl(String url) {
        URI uri = URI.create(url).normalize();
        Matcher match = RECORDS.matcher(uri.getPath());
        if (!match.find()) {
            return null;
        }
        String storage = null;
        if (uri.getRawQuery() != null) {
            for (String part : uri.getRawQuery().split("&")) {
                String[] pair = part.split("=", 2);
                if ("storage".equals(URLDecoder.decode(pair[0], StandardCharsets.UTF_8))) {
                    String value = pair.length == 2 ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "";
                    if (storage != null && !storage.equals(value)) {
                        throw new IllegalArgumentException("Ambiguous SmartData storage.");
                    }
                    storage = value;
                }
            }
        }
        return new SmartDataTable(storage == null ? "public" : storage, match.group(1));
    }
}
