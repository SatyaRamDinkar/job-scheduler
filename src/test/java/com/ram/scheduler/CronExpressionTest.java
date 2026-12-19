package com.ram.scheduler;

import org.junit.jupiter.api.Test;

import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class CronExpressionTest {

    @Test
    void everyMinuteAdvancesByOneMinute() {
        CronExpression cron = CronExpression.parse("* * * * *");
        ZonedDateTime base = ZonedDateTime.of(2026, 6, 15, 10, 30, 45, 0, ZoneOffset.UTC);
        ZonedDateTime next = cron.nextExecution(base);

        assertEquals(ZonedDateTime.of(2026, 6, 15, 10, 31, 0, 0, ZoneOffset.UTC), next);
    }

    @Test
    void stepAndListExpressions() {
        CronExpression cron = CronExpression.parse("*/15 9,12 * * 1-5");
        // 2026-06-15 is a Monday
        ZonedDateTime base = ZonedDateTime.of(2026, 6, 15, 9, 16, 0, 0, ZoneOffset.UTC);
        assertEquals(ZonedDateTime.of(2026, 6, 15, 9, 30, 0, 0, ZoneOffset.UTC), cron.nextExecution(base));

        ZonedDateTime afterNine = ZonedDateTime.of(2026, 6, 15, 9, 50, 0, 0, ZoneOffset.UTC);
        assertEquals(ZonedDateTime.of(2026, 6, 15, 12, 0, 0, 0, ZoneOffset.UTC), cron.nextExecution(afterNine));
    }

    @Test
    void monthRollover() {
        CronExpression cron = CronExpression.parse("0 0 1 * *");
        ZonedDateTime janEnd = ZonedDateTime.of(2026, 1, 31, 23, 59, 0, 0, ZoneOffset.UTC);
        assertEquals(ZonedDateTime.of(2026, 2, 1, 0, 0, 0, 0, ZoneOffset.UTC), cron.nextExecution(janEnd));
    }

    @Test
    void leapYearFeb29() {
        CronExpression cron = CronExpression.parse("0 0 29 2 *");
        ZonedDateTime base = ZonedDateTime.of(2025, 3, 1, 0, 0, 0, 0, ZoneOffset.UTC);
        assertEquals(ZonedDateTime.of(2028, 2, 29, 0, 0, 0, 0, ZoneOffset.UTC), cron.nextExecution(base));
    }

    @Test
    void rejectsInvalidExpressions() {
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse(null));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("   "));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("* * * *"));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("60 * * * *"));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("* 24 * * *"));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("10-5 * * * *"));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("*/0 * * * *"));
        assertThrows(IllegalArgumentException.class, () -> CronExpression.parse("abc * * * *"));
    }

    @Test
    void scheduleCronCanBeScheduledAndCancelled() {
        try (Scheduler scheduler = new Scheduler(1)) {
            CronExpression cron = CronExpression.parse("* * * * *");
            Job<String> job = new Job<>("cron-job", 1, () -> "tick");
            Future<Void> handle = scheduler.scheduleCron(job, cron);

            assertFalse(handle.isDone());
            assertTrue(handle.cancel(false));
            assertTrue(handle.isCancelled());
        }
    }
}
