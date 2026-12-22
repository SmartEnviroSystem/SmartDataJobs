package de.smartdata.jobs.threads;

import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Cron fields: minute, hour, day of month, month, weekday, with optional leading seconds.
 * Supports ranges, lists, steps, named months and weekdays, and macros such as @daily.
 * If both day fields are restricted, either one can match.
 */
public final class CronExpression {

    private static final Map<String, String> MACROS = Map.of(
            "@yearly", "0 0 1 1 *", "@annually", "0 0 1 1 *", "@monthly", "0 0 1 * *",
            "@weekly", "0 0 * * 0", "@daily", "0 0 * * *", "@midnight", "0 0 * * *",
            "@hourly", "0 * * * *");
    private static final List<String> MONTHS = List.of("JAN", "FEB", "MAR", "APR", "MAY", "JUN",
            "JUL", "AUG", "SEP", "OCT", "NOV", "DEC");
    private static final List<String> WEEKDAYS = List.of("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT");
    // Cover leap-day gaps, including years such as 2100.
    private static final int SEARCH_YEARS = 8;

    private final String expression;
    private final BitSet seconds;
    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet days;
    private final BitSet months;
    private final BitSet weekdays;
    private final boolean anyDay;
    private final boolean anyWeekday;

    private CronExpression(String expression, String[] fields) {
        this.expression = expression;
        int f = 0;
        this.seconds = fields.length == 6 ? field(fields[f++], 0, 59, null, "second") : field("0", 0, 59, null, "second");
        this.minutes = field(fields[f++], 0, 59, null, "minute");
        this.hours = field(fields[f++], 0, 23, null, "hour");
        this.anyDay = isAny(fields[f]);
        this.days = field(fields[f++], 1, 31, null, "day of month");
        this.months = field(fields[f++], 1, 12, MONTHS, "month");
        this.anyWeekday = isAny(fields[f]);
        BitSet weekdayBits = field(fields[f], 0, 7, WEEKDAYS, "day of week");
        if (weekdayBits.get(7)) {
            weekdayBits.set(0);
        }
        this.weekdays = weekdayBits;
    }

    public static CronExpression parse(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("The cron expression is empty.");
        }
        String trimmed = expression.trim();
        String[] fields = MACROS.getOrDefault(trimmed.toLowerCase(Locale.ROOT), trimmed).split("\\s+");
        if (fields.length != 5 && fields.length != 6) {
            throw new IllegalArgumentException("The cron expression >" + trimmed + "< needs 5 fields (minute hour day month weekday) or 6 with leading seconds, not " + fields.length + ".");
        }
        return new CronExpression(trimmed, fields);
    }

    /** Returns the next match strictly after the given time, or null if the search finds none. */
    public ZonedDateTime next(ZonedDateTime after) {
        ZonedDateTime t = after.truncatedTo(ChronoUnit.SECONDS).plusSeconds(1);
        int lastYear = t.getYear() + SEARCH_YEARS;
        while (t.getYear() <= lastYear) {
            if (!months.get(t.getMonthValue())) {
                t = t.withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS).plusMonths(1);
            } else if (!dayMatches(t)) {
                t = t.truncatedTo(ChronoUnit.DAYS).plusDays(1);
            } else if (!hours.get(t.getHour())) {
                t = t.truncatedTo(ChronoUnit.HOURS).plusHours(1);
            } else if (!minutes.get(t.getMinute())) {
                t = t.truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
            } else if (!seconds.get(t.getSecond())) {
                t = t.plusSeconds(1);
            } else {
                return t;
            }
        }
        return null;
    }

    private boolean dayMatches(ZonedDateTime t) {
        boolean day = days.get(t.getDayOfMonth());
        boolean weekday = weekdays.get(t.getDayOfWeek().getValue() % 7);
        if (anyDay || anyWeekday) {
            return day && weekday;
        }
        return day || weekday;
    }

    private static boolean isAny(String field) {
        return field.equals("*") || field.equals("?");
    }

    private static BitSet field(String field, int min, int max, List<String> names, String label) {
        BitSet bits = new BitSet(max + 1);
        for (String part : field.split(",", -1)) {
            String range = part;
            int step = 1;
            int slash = part.indexOf('/');
            if (slash >= 0) {
                range = part.substring(0, slash);
                step = number(part.substring(slash + 1), 1, max, null, label, field);
            }
            int from;
            int to;
            if (range.equals("*") || range.equals("?")) {
                from = min;
                to = max;
            } else if (range.indexOf('-') > 0) {
                int dash = range.indexOf('-');
                from = number(range.substring(0, dash), min, max, names, label, field);
                to = number(range.substring(dash + 1), min, max, names, label, field);
                if (to < from) {
                    throw new IllegalArgumentException("The " + label + " range >" + range + "< ends before it starts.");
                }
            } else {
                from = number(range, min, max, names, label, field);
                to = slash >= 0 ? max : from;
            }
            for (int value = from; value <= to; value += step) {
                bits.set(value);
            }
        }
        return bits;
    }

    private static int number(String text, int min, int max, List<String> names, String label, String field) {
        if (names != null) {
            int index = names.indexOf(text.toUpperCase(Locale.ROOT));
            if (index >= 0) {
                return index + (min == 1 ? 1 : 0);
            }
        }
        try {
            int value = Integer.parseInt(text);
            if (value >= min && value <= max) {
                return value;
            }
        } catch (NumberFormatException ex) {
            // Use the same error message for malformed and out-of-range values.
        }
        throw new IllegalArgumentException("The " + label + " field >" + field + "< has the invalid value >" + text + "< (allowed " + min + "-" + max + ").");
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof CronExpression cron && expression.equals(cron.expression);
    }

    @Override
    public int hashCode() {
        return expression.hashCode();
    }

    @Override
    public String toString() {
        return expression;
    }
}
