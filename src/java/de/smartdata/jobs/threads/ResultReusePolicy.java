package de.smartdata.jobs.threads;

import jakarta.json.Json;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonReader;
import jakarta.json.JsonValue;
import java.io.StringReader;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/** Evaluates one logged dependency at the time a replay is planned or started. */
public final class ResultReusePolicy {

    public enum Verdict { REUSE, RERUN, NOT_NEEDED }

    public record Decision(Verdict verdict, String reason, Instant validUntil,
                           UUID inputFromRunId, JsonObject preJobInfo) {}

    private static final Set<String> BOUNDED = Set.of("CommandExecution");
    private static final Set<String> DURABLE = Set.of("WriteData", "Mail", "SendNotification", "DeleteData");

    private ResultReusePolicy() {}

    /** @param ranElsewhere the predecessor job ran in another run since, so its output may be overwritten */
    public static Decision decide(JsonObject parent, JsonObject successor, JsonObject job,
                                  JsonObject edge, Instant now, boolean ranElsewhere) {
        if (edge == null || !edge.getBoolean("active", false)) {
            return rerun("no unique active chain edge");
        }
        if (!edge.getBoolean("propagateinput", true)) {
            return new Decision(Verdict.NOT_NEEDED, "edge does not propagate input", null, null, null);
        }
        JsonObject input = readObject(successor.getString("input", null));
        if (input != null && input.containsKey("prejobinfo") && input.isNull("prejobinfo")) {
            return new Decision(Verdict.NOT_NEEDED, "original run received no predecessor input", null, null, null);
        }
        String state = parent.getString("runstate", "unknown");
        if (!"finished".equals(state)) {
            return rerun("predecessor run is " + state);
        }
        if (job == null) {
            return rerun("predecessor job definition is missing");
        }
        Boolean reusable = flag(job, "reusable");
        if (Boolean.FALSE.equals(reusable)) {
            return rerun("predecessor job has reusable=false");
        }
        if (Boolean.FALSE.equals(flag(edge, "reuseallowed"))) {
            return rerun("chain edge has reuseallowed=false");
        }
        // reusable=null derives reusability from what we know, true skips that.
        boolean derive = reusable == null;
        if (derive && ranElsewhere) {
            return rerun("predecessor job ran again in another run since");
        }
        String scope = job.getString("resultscope", "chainrun");
        String chain = parent.getString("chainrunid", null);
        if (!Set.of("chainrun", "job", "global").contains(scope.toLowerCase(Locale.ROOT))
                || chain == null || !chain.equals(successor.getString("chainrunid", null))) {
            return rerun("result outside this replay's scope");
        }
        String action = job.getString("action", "");
        if (derive && "ReadData".equals(action)) {
            return rerun("read jobs must fetch fresh data");
        }
        if (derive && !DURABLE.contains(action) && !BOUNDED.contains(action)) {
            return rerun("action does not support result reuse");
        }
        String basis = job.getString("resultttlbasis", "wallclock");
        if (!"wallclock".equalsIgnoreCase(basis) && !"schedule".equalsIgnoreCase(basis)) {
            return rerun("no verifiable deadline for TTL basis " + basis);
        }

        int ttl = job.getInt("resultttlsecs", -1);
        if (ttl == 0 || ttl < -1) {
            return rerun("TTL does not permit reuse");
        }
        int maxAge = edge.getInt("maxageresultsecs", -1);
        if (maxAge == 0 || maxAge < -1) {
            return rerun("edge does not permit reuse");
        }
        if (maxAge > 0) {
            ttl = ttl == -1 ? maxAge : Math.min(ttl, maxAge);
        }
        if ("schedule".equalsIgnoreCase(basis)) {
            int period = job.getInt("repeatsecs", 0);
            if (period <= 0) {
                return rerun("no repeat interval for schedule-based validity");
            }
            ttl = ttl == -1 ? period : Math.min(ttl, period);
        }
        Instant deadline;
        try {
            deadline = parent.containsKey("resultvaliduntil") && !parent.isNull("resultvaliduntil")
                    ? Instant.parse(parent.getString("resultvaliduntil")) : null;
            if (ttl > 0) {
                Instant ageLimit = Instant.parse(parent.getString("ts", "")).plusSeconds(ttl);
                if (deadline == null || ageLimit.isBefore(deadline)) {
                    deadline = ageLimit;
                }
            }
        } catch (DateTimeParseException ex) {
            return rerun("invalid result timestamp");
        }
        if (derive && deadline == null && BOUNDED.contains(action)) {
            return rerun("action requires a finite result lifetime");
        }
        if (deadline != null && !now.isBefore(deadline)) {
            return new Decision(Verdict.RERUN, "stored result expired", deadline, null, null);
        }

        JsonObject result = readObject(parent.getString("result", null));
        if (result == null) {
            return rerun("stored result is missing or unreadable");
        }
        JsonObject saved = input != null && input.get("prejobinfo") instanceof JsonObject info ? info : null;
        if (saved != null && (!parent.get("datajob_id").equals(saved.get("id"))
                || !action.equals(saved.getString("action", action))
                || (saved.containsKey("result") && !result.equals(saved.get("result"))))) {
            return rerun("saved input does not match the predecessor");
        }
        JsonObject parentInput = readObject(parent.getString("input", null));
        JsonObject params = saved != null && saved.get("params") instanceof JsonObject captured ? captured : null;
        if (params == null && parentInput != null && parentInput.get("params") instanceof JsonObject captured) {
            params = captured;
        }
        if (params == null) {
            return rerun("predecessor parameters are missing");
        }
        JsonObjectBuilder info = saved == null ? Json.createObjectBuilder() : Json.createObjectBuilder(saved);
        info.add("id", parent.get("datajob_id")).add("params", params).add("result", result);
        return new Decision(Verdict.REUSE, "stored result is valid", deadline,
                UUID.fromString(parent.getString("runid")), info.build());
    }

    private static Boolean flag(JsonObject row, String name) {
        JsonValue value = row.get(name);
        if (value == null) {
            return null;
        }
        return switch (value.getValueType()) {
            case TRUE -> Boolean.TRUE;
            case FALSE -> Boolean.FALSE;
            default -> null;
        };
    }

    static Decision rerun(String reason) {
        return new Decision(Verdict.RERUN, reason, null, null, null);
    }

    private static JsonObject readObject(String text) {
        if (text == null) {
            return null;
        }
        try (JsonReader reader = Json.createReader(new StringReader(text))) {
            return reader.readObject();
        } catch (jakarta.json.JsonException ex) {
            return null;
        }
    }
}
