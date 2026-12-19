package com.ram.scheduler;

import java.time.DayOfWeek;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.BitSet;
import java.util.Objects;

/**
 * Parses and evaluates standard 5-field cron expressions:
 * {@code minute hour day-of-month month day-of-week}.
 *
 * <p>Supports {@code *}, single values, ranges ({@code 1-5}), steps ({@code *&#47;5}, {@code 1-10/2}),
 * and comma-separated lists ({@code 1,3,5}). Day-of-week accepts {@code 0-7} where both
 * {@code 0} and {@code 7} represent Sunday.
 */
public final class CronExpression {
    private static final int MAX_SEARCH_YEARS = 4;

    private final String expression;
    private final BitSet minutes;     // 0-59
    private final BitSet hours;       // 0-23
    private final BitSet daysOfMonth; // 1-31
    private final BitSet months;      // 1-12
    private final BitSet daysOfWeek;  // 0-6 (0 = Sunday, 1 = Monday ... 6 = Saturday)

    private CronExpression(
            String expression,
            BitSet minutes,
            BitSet hours,
            BitSet daysOfMonth,
            BitSet months,
            BitSet daysOfWeek) {
        this.expression = expression;
        this.minutes = minutes;
        this.hours = hours;
        this.daysOfMonth = daysOfMonth;
        this.months = months;
        this.daysOfWeek = daysOfWeek;
    }

    /**
     * Parses a 5-field cron expression string.
     *
     * @param expression cron string in {@code min hour dom month dow} format
     * @return parsed {@link CronExpression}
     * @throws IllegalArgumentException if the expression is null, blank, or invalid
     */
    public static CronExpression parse(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new IllegalArgumentException("Cron expression must not be null or blank");
        }
        String[] fields = expression.trim().split("\\s+");
        if (fields.length != 5) {
            throw new IllegalArgumentException(
                    "Cron expression must have exactly 5 fields, got " + fields.length + ": " + expression);
        }

        BitSet minutes = parseField(fields[0], 0, 59, false);
        BitSet hours = parseField(fields[1], 0, 23, false);
        BitSet daysOfMonth = parseField(fields[2], 1, 31, false);
        BitSet months = parseField(fields[3], 1, 12, false);
        BitSet daysOfWeek = parseField(fields[4], 0, 7, true);

        return new CronExpression(expression.trim(), minutes, hours, daysOfMonth, months, daysOfWeek);
    }

    /**
     * Computes the next firing time strictly after {@code after}.
     *
     * @param after reference timestamp
     * @return the next matching {@link ZonedDateTime}
     * @throws IllegalStateException if no matching time is found within {@value #MAX_SEARCH_YEARS} years
     */
    public ZonedDateTime nextExecution(ZonedDateTime after) {
        Objects.requireNonNull(after, "after must not be null");
        ZonedDateTime candidate = after.truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        ZonedDateTime limit = after.plusYears(MAX_SEARCH_YEARS);

        while (!candidate.isAfter(limit)) {
            if (!months.get(candidate.getMonthValue())) {
                candidate = candidate.plusMonths(1).withDayOfMonth(1).withHour(0).withMinute(0);
                continue;
            }
            if (!daysOfMonth.get(candidate.getDayOfMonth()) || !matchesDayOfWeek(candidate.getDayOfWeek())) {
                candidate = candidate.plusDays(1).withHour(0).withMinute(0);
                continue;
            }
            if (!hours.get(candidate.getHour())) {
                candidate = candidate.plusHours(1).withMinute(0);
                continue;
            }
            if (!minutes.get(candidate.getMinute())) {
                candidate = candidate.plusMinutes(1);
                continue;
            }
            return candidate;
        }
        throw new IllegalStateException("No matching execution time found within " + MAX_SEARCH_YEARS + " years for: " + expression);
    }

    /**
     * Returns the normalized cron expression string.
     *
     * @return cron expression
     */
    public String getExpression() {
        return expression;
    }

    private boolean matchesDayOfWeek(DayOfWeek dow) {
        // java.time.DayOfWeek: MONDAY=1 .. SUNDAY=7; normalize Sunday to 0.
        int normalized = dow.getValue() % 7;
        return daysOfWeek.get(normalized);
    }

    private static BitSet parseField(String field, int min, int max, boolean isDayOfWeek) {
        BitSet bits = new BitSet(max + 1);
        String[] parts = field.split(",", -1);
        for (String part : parts) {
            if (part.isEmpty()) {
                throw new IllegalArgumentException("Empty list element in cron field: " + field);
            }
            parsePart(part, min, max, isDayOfWeek, bits);
        }
        if (bits.isEmpty()) {
            throw new IllegalArgumentException("Cron field matched no values: " + field);
        }
        return bits;
    }

    private static void parsePart(String part, int min, int max, boolean isDayOfWeek, BitSet bits) {
        int step = 1;
        String rangePart = part;
        int slashIdx = part.indexOf('/');
        if (slashIdx >= 0) {
            if (part.indexOf('/', slashIdx + 1) >= 0) {
                throw new IllegalArgumentException("Invalid step syntax in cron field: " + part);
            }
            rangePart = part.substring(0, slashIdx);
            String stepStr = part.substring(slashIdx + 1);
            step = parseInt(stepStr, part);
            if (step <= 0) {
                throw new IllegalArgumentException("Step must be > 0 in cron field: " + part);
            }
        }

        int start;
        int end;
        if ("*".equals(rangePart)) {
            start = min;
            end = max;
        } else {
            int dashIdx = rangePart.indexOf('-');
            if (dashIdx >= 0) {
                start = parseInt(rangePart.substring(0, dashIdx), part);
                end = parseInt(rangePart.substring(dashIdx + 1), part);
                if (start > end) {
                    throw new IllegalArgumentException("Range start > end in cron field: " + part);
                }
            } else {
                start = parseInt(rangePart, part);
                end = (slashIdx >= 0) ? max : start;
            }
        }

        if (start < min || end > max) {
            throw new IllegalArgumentException(
                    "Value out of bounds [" + min + "-" + max + "] in cron field: " + part);
        }

        for (int v = start; v <= end; v += step) {
            int normalized = (isDayOfWeek && v == 7) ? 0 : v;
            bits.set(normalized);
        }
    }

    private static int parseInt(String s, String context) {
        try {
            return Integer.parseInt(s);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer '" + s + "' in cron field: " + context, e);
        }
    }
}
