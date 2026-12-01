package de.smartdata.jobs.threads;

import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import java.util.Locale;

/** Terminal action verdict shared by the run log and the chain's onerror policy. */
enum RunOutcome {
    FINISHED, FAILED, ERROR, TIMEOUT, STOPPED, SKIPPED;

    String value() {
        return name().toLowerCase(Locale.ROOT);
    }

    boolean isError() {
        return this == FAILED || this == ERROR || this == TIMEOUT;
    }

    static RunOutcome from(JsonObject result) {
        String state = result.getString("state", "");
        return switch (state) {
            case "finished", "connected", "nothing todo", "finished without backwrite", "new file found" -> FINISHED;
            case "stopped" -> STOPPED;
            case "skipped" -> SKIPPED;
            case "timeout" -> TIMEOUT;
            case "error", "failed" -> {
                String message = result.getString("statemsg", result.getString("stateMsg", "")).toLowerCase(Locale.ROOT);
                if (message.contains("timeout") || message.contains("timed out")) {
                    yield TIMEOUT;
                }
                yield "error".equals(state) ? ERROR : FAILED;
            }
            case "" -> {
                // Flag files, notifications and trigger checks return a numeric status.
                if (result.containsKey("error")) {
                    yield FAILED;
                }
                if (result.get("status") instanceof JsonNumber status) {
                    int code = status.intValue();
                    yield code >= 100 && code < 400 ? FINISHED : FAILED;
                }
                yield ERROR;
            }
            default -> state.startsWith("no new file in the last ") && state.endsWith(" seconds")
                    ? FINISHED : FAILED;
        };
    }
}
