package com.playlistrx.app

import com.playlistrx.app.domain.ScheduleFrequency
import com.playlistrx.app.domain.ScheduleSettings
import com.playlistrx.app.worker.RefillScheduler
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.ZoneId
import java.time.ZonedDateTime

class RefillSchedulerTest {

    private val zone = ZoneId.of("America/New_York")

    @Test
    fun dailyAt3AmBefore3AmRunsSameDay() {
        val now = ZonedDateTime.of(2026, 12, 29, 1, 15, 0, 0, zone)
        val settings = ScheduleSettings(frequency = ScheduleFrequency.DAILY, hourOfDay = 3, minuteOfHour = 0)
        val next = RefillScheduler.computeNextRunTime(settings, now)
        assertEquals(29, next.dayOfMonth)
        assertEquals(3, next.hour)
        assertEquals(0, next.minute)
    }

    @Test
    fun dailyAt3AmAfter3AmRunsNextDay() {
        val now = ZonedDateTime.of(2026, 12, 29, 10, 5, 0, 0, zone)
        val settings = ScheduleSettings(frequency = ScheduleFrequency.DAILY, hourOfDay = 3, minuteOfHour = 0)
        val next = RefillScheduler.computeNextRunTime(settings, now)
        assertEquals(30, next.dayOfMonth)
        assertEquals(3, next.hour)
        assertEquals(0, next.minute)
    }

    @Test
    fun customIntervalAddsExactHours() {
        val now = ZonedDateTime.of(2026, 12, 29, 10, 0, 0, 0, zone)
        val settings = ScheduleSettings(frequency = ScheduleFrequency.CUSTOM_HOURS, customIntervalHours = 6)
        val next = RefillScheduler.computeNextRunTime(settings, now)
        assertEquals(16, next.hour)
    }

    @Test
    fun isRunMissedDetectsOverdueScheduledRuns() {
        val target = 1_000_000L
        // Past target with no run since target -> missed!
        assertTrue(RefillScheduler.isRunMissed(target, lastSuccessfulRunEpochMs = 500_000L, nowEpochMs = 1_200_000L))
        // Past target, but a run already succeeded after target -> NOT missed
        assertFalse(RefillScheduler.isRunMissed(target, lastSuccessfulRunEpochMs = 1_050_000L, nowEpochMs = 1_200_000L))
        // Target is still in the future -> NOT missed
        assertFalse(RefillScheduler.isRunMissed(target, lastSuccessfulRunEpochMs = 500_000L, nowEpochMs = 900_000L))
        // No target armed -> NOT missed
        assertFalse(RefillScheduler.isRunMissed(0L, lastSuccessfulRunEpochMs = 0L, nowEpochMs = 1_200_000L))
    }
}
