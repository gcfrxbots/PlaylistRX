package com.playlistrx.app.worker

import android.content.Context
import androidx.work.Constraints
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import com.playlistrx.app.domain.ScheduleFrequency
import com.playlistrx.app.domain.ScheduleSettings
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit

object RefillScheduler {
    const val UNIQUE_WORK_NAME = "playlistrx_scheduled_refill"
    private val displayFormatter = DateTimeFormatter.ofPattern("EEE h:mm a")

    /**
     * Pure calculation of the next run timestamp, testable without Android runtime.
     */
    fun computeNextRunTime(
        settings: ScheduleSettings,
        now: ZonedDateTime = ZonedDateTime.now()
    ): ZonedDateTime {
        return when (settings.frequency) {
            ScheduleFrequency.DAILY -> {
                val candidate = now
                    .withHour(settings.hourOfDay.coerceIn(0, 23))
                    .withMinute(settings.minuteOfHour.coerceIn(0, 59))
                    .withSecond(0)
                    .withNano(0)
                if (candidate.isAfter(now.plusMinutes(1))) candidate else candidate.plusDays(1)
            }
            ScheduleFrequency.EVERY_2_DAYS -> {
                val candidate = now
                    .withHour(settings.hourOfDay.coerceIn(0, 23))
                    .withMinute(settings.minuteOfHour.coerceIn(0, 59))
                    .withSecond(0)
                    .withNano(0)
                if (candidate.isAfter(now.plusMinutes(1))) candidate else candidate.plusDays(2)
            }
            ScheduleFrequency.WEEKLY -> {
                val candidate = now
                    .withHour(settings.hourOfDay.coerceIn(0, 23))
                    .withMinute(settings.minuteOfHour.coerceIn(0, 59))
                    .withSecond(0)
                    .withNano(0)
                if (candidate.isAfter(now.plusMinutes(1))) candidate else candidate.plusWeeks(1)
            }
            ScheduleFrequency.EVERY_12_HOURS -> {
                val candidate = now
                    .withHour(settings.hourOfDay.coerceIn(0, 23))
                    .withMinute(settings.minuteOfHour.coerceIn(0, 59))
                    .withSecond(0)
                    .withNano(0)
                when {
                    candidate.isAfter(now.plusMinutes(1)) -> candidate
                    candidate.plusHours(12).isAfter(now.plusMinutes(1)) -> candidate.plusHours(12)
                    else -> candidate.plusHours(24)
                }
            }
            ScheduleFrequency.CUSTOM_HOURS -> {
                now.plusHours(settings.customIntervalHours.coerceIn(1, 336).toLong())
            }
        }
    }

    fun computeDelayMs(
        settings: ScheduleSettings,
        now: ZonedDateTime = ZonedDateTime.now()
    ): Long {
        val next = computeNextRunTime(settings, now)
        return Duration.between(now, next).toMillis().coerceAtLeast(60_000L)
    }

    fun formatNextRunLabel(
        settings: ScheduleSettings,
        now: ZonedDateTime = ZonedDateTime.now()
    ): String {
        if (!settings.enabled) return "Auto-refill paused"
        val next = computeNextRunTime(settings, now)
        val sameDay = next.toLocalDate() == now.toLocalDate()
        val tomorrow = next.toLocalDate() == now.toLocalDate().plusDays(1)
        val timeText = next.format(DateTimeFormatter.ofPattern("h:mm a"))
        return when {
            sameDay -> "Today · $timeText"
            tomorrow -> "Tomorrow · $timeText"
            else -> next.format(displayFormatter)
        }
    }

    fun scheduleNext(context: Context, settings: ScheduleSettings) {
        val wm = WorkManager.getInstance(context)
        if (!settings.enabled) {
            wm.cancelUniqueWork(UNIQUE_WORK_NAME)
            return
        }
        val delayMs = computeDelayMs(settings)
        val constraints = Constraints.Builder()
            .setRequiredNetworkType(
                if (settings.requireUnmeteredNetwork) NetworkType.UNMETERED else NetworkType.CONNECTED
            )
            .setRequiresBatteryNotLow(settings.requireBatteryNotLow)
            .setRequiresCharging(settings.requireCharging)
            .build()

        val request = OneTimeWorkRequestBuilder<RefillWorker>()
            .setInitialDelay(delayMs, TimeUnit.MILLISECONDS)
            .setConstraints(constraints)
            .addTag(UNIQUE_WORK_NAME)
            .build()

        wm.enqueueUniqueWork(UNIQUE_WORK_NAME, ExistingWorkPolicy.REPLACE, request)
    }
}
