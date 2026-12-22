package de.smartdata.jobs.threads;

import de.ngi.restutils.DateTimeParser;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonString;
import java.time.ZoneId;
import java.time.ZonedDateTime;

/** A wall-clock cron schedule with optional bounds, or a one-shot at start. */
record PipelineTimer(CronExpression cron, ZonedDateTime start, ZonedDateTime stop) {

    /** Returns null for a disabled timer. */
    static PipelineTimer of(JsonObject pipeline) {
        if (!pipeline.getBoolean("timerenabled", false)) {
            return null;
        }
        String cron = text(pipeline, "timercron");
        if (cron == null && pipeline.get("timerrepeatsecs") instanceof JsonNumber seconds && seconds.intValue() > 0) {
            throw new IllegalArgumentException("Convert the legacy interval to cron in Admin Setup before scheduling.");
        }
        return new PipelineTimer(cron != null ? CronExpression.parse(cron) : null,
                time(pipeline, "timerstart"), time(pipeline, "timerstop"));
    }

    /** Returns the next firing strictly after the given time, if any. */
    ZonedDateTime next(ZonedDateTime after) {
        ZonedDateTime next;
        if (cron == null) {
            next = start != null && start.isAfter(after) ? start : null;
        } else {
            // Include start when it matches the expression.
            ZonedDateTime from = start != null && start.minusNanos(1).isAfter(after) ? start.minusNanos(1) : after;
            next = cron.next(from);
        }
        return next != null && hasEnded(next) ? null : next;
    }

    boolean hasEnded(ZonedDateTime time) {
        return stop != null && time.isAfter(stop);
    }

    private static String text(JsonObject pipeline, String key) {
        return pipeline.get(key) instanceof JsonString value && !value.getString().isBlank() ? value.getString().trim() : null;
    }

    private static ZonedDateTime time(JsonObject pipeline, String key) {
        String value = text(pipeline, key);
        if (value == null) {
            return null;
        }
        try {
            return DateTimeParser.parseTimestamp(value).toLocalDateTime().atZone(ZoneId.systemDefault());
        } catch (RuntimeException ex) {
            throw new IllegalArgumentException("The " + key + " >" + value + "< is no valid timestamp.", ex);
        }
    }
}
