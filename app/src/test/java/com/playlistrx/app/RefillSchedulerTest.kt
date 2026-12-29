package com.playlistrx.app

import com.playlistrx.app.domain.ScheduleFrequency
import com.playlistrx.app.domain.ScheduleSettings
import com.playlistrx.app.worker.RefillScheduler
import org.junit.Assert.assertEquals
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
}
