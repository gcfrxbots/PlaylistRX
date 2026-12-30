package com.playlistrx.app.worker

import android.annotation.SuppressLint
import android.app.AlarmManager
import android.app.PendingIntent
import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.PowerManager
import android.provider.Settings
import androidx.work.Constraints
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.OutOfQuotaPolicy
import androidx.work.WorkManager
import com.playlistrx.app.domain.ScheduleFrequency
import com.playlistrx.app.domain.ScheduleSettings
import java.time.Duration
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit

object RefillScheduler {
    const val UNIQUE_WORK_NAME = "playlistrx_scheduled_refill"
    const val UNIQUE_IMMEDIATE_WORK_NAME = "playlistrx_scheduled_refill_now"
    private const val ALARM_REQUEST_CODE = 4201
    private const val PREFS_NAME = "playlistrx_scheduler_prefs"
    private const val KEY_TARGET_EPOCH_MS = "target_epoch_ms"
    private const val KEY_SCHEDULE_SIGNATURE = "schedule_signature"
    private const val BACKUP_WORK_GRACE_MS = 2L * 60L * 1000L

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

    /**
     * Pure check determining whether a previously armed scheduled run was missed
     * (e.g., blocked by Doze or HyperOS battery restrictions overnight).
     */
    fun isRunMissed(
        scheduledTargetEpochMs: Long,
        lastSuccessfulRunEpochMs: Long,
        nowEpochMs: Long
    ): Boolean {
        return scheduledTargetEpochMs > 0L &&
            nowEpochMs > scheduledTargetEpochMs &&
            lastSuccessfulRunEpochMs < scheduledTargetEpochMs
    }

    fun formatNextRunLabel(
        settings: ScheduleSettings,
        now: ZonedDateTime = ZonedDateTime.now()
    ): String {
        if (!settings.enabled) return "Auto-run paused"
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

    /**
     * Called on app startup: preserves any pending future scheduled run instead of pushing it forward,
     * and catches up immediately if an overnight run was missed while the device slept.
     */
    fun ensureScheduled(
        context: Context,
        settings: ScheduleSettings,
        lastSuccessfulRunEpochMs: Long
    ) {
        if (!settings.enabled) {
            cancelAll(context)
            return
        }
        val prefs = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
        val savedTargetMs = prefs.getLong(KEY_TARGET_EPOCH_MS, 0L)
        val savedSig = prefs.getString(KEY_SCHEDULE_SIGNATURE, null)
        val currentSig = signatureOf(settings)
        val nowMs = System.currentTimeMillis()

        if (savedSig != currentSig || savedTargetMs <= 0L) {
            scheduleNext(context, settings)
            return
        }

        if (savedTargetMs > nowMs) {
            // Keep existing WorkManager job untouched, just ensure AlarmManager alarm is armed for the same target.
            armAlarm(context, savedTargetMs)
            enqueueBackupWork(context, settings, (savedTargetMs - nowMs).coerceAtLeast(60_000L) + BACKUP_WORK_GRACE_MS, ExistingWorkPolicy.KEEP)
            return
        }

        // Target time already passed!
        if (isRunMissed(savedTargetMs, lastSuccessfulRunEpochMs, nowMs)) {
            enqueueImmediateScheduledRun(context, settings)
        } else {
            scheduleNext(context, settings)
        }
    }

    /**
     * Arms the next scheduled run using BOTH AlarmManager (Doze wake-up) AND a WorkManager backup
     * (+2 min grace so AlarmManager normally fires first without double-running).
     */
    fun scheduleNext(context: Context, settings: ScheduleSettings) {
        if (!settings.enabled) {
            cancelAll(context)
            return
        }
        val nextRun = computeNextRunTime(settings)
        val nowMs = System.currentTimeMillis()
        val triggerAtMs = nextRun.toInstant().toEpochMilli().coerceAtLeast(nowMs + 60_000L)
        val delayMs = (triggerAtMs - nowMs).coerceAtLeast(60_000L)

        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit()
            .putLong(KEY_TARGET_EPOCH_MS, triggerAtMs)
            .putString(KEY_SCHEDULE_SIGNATURE, signatureOf(settings))
            .apply()

        armAlarm(context, triggerAtMs)
        enqueueBackupWork(context, settings, delayMs + BACKUP_WORK_GRACE_MS, ExistingWorkPolicy.REPLACE)
    }

    fun enqueueImmediateScheduledRun(context: Context, settings: ScheduleSettings) {
        val wm = WorkManager.getInstance(context)
        val constraints = Constraints.Builder()
            .setRequiredNetworkType(
                if (settings.requireUnmeteredNetwork) NetworkType.UNMETERED else NetworkType.CONNECTED
            )
            .build()

        val request = OneTimeWorkRequestBuilder<RefillWorker>()
            .setConstraints(constraints)
            .setExpedited(OutOfQuotaPolicy.RUN_AS_NON_EXPEDITED_WORK_REQUEST)
            .addTag(UNIQUE_IMMEDIATE_WORK_NAME)
            .build()

        wm.enqueueUniqueWork(UNIQUE_IMMEDIATE_WORK_NAME, ExistingWorkPolicy.KEEP, request)
    }

    private fun cancelAll(context: Context) {
        WorkManager.getInstance(context).cancelUniqueWork(UNIQUE_WORK_NAME)
        WorkManager.getInstance(context).cancelUniqueWork(UNIQUE_IMMEDIATE_WORK_NAME)
        val am = context.getSystemService(Context.ALARM_SERVICE) as? AlarmManager
        am?.cancel(buildAlarmPendingIntent(context))
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit()
            .remove(KEY_TARGET_EPOCH_MS)
            .apply()
    }

    private fun enqueueBackupWork(
        context: Context,
        settings: ScheduleSettings,
        delayMs: Long,
        policy: ExistingWorkPolicy
    ) {
        val wm = WorkManager.getInstance(context)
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

        wm.enqueueUniqueWork(UNIQUE_WORK_NAME, policy, request)
    }

    @SuppressLint("MissingPermission")
    private fun armAlarm(context: Context, triggerAtMs: Long) {
        val am = context.getSystemService(Context.ALARM_SERVICE) as? AlarmManager ?: return
        val pi = buildAlarmPendingIntent(context)
        runCatching {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                if (am.canScheduleExactAlarms()) {
                    am.setExactAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, triggerAtMs, pi)
                } else {
                    am.setAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, triggerAtMs, pi)
                }
            } else {
                am.setExactAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, triggerAtMs, pi)
            }
        }
    }

    private fun buildAlarmPendingIntent(context: Context): PendingIntent {
        val intent = Intent(context, ScheduledRefillAlarmReceiver::class.java)
        return PendingIntent.getBroadcast(
            context,
            ALARM_REQUEST_CODE,
            intent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
    }

    private fun signatureOf(settings: ScheduleSettings): String =
        "${settings.enabled}:${settings.frequency.name}:${settings.hourOfDay}:${settings.minuteOfHour}:" +
            "${settings.customIntervalHours}:${settings.requireUnmeteredNetwork}:" +
            "${settings.requireBatteryNotLow}:${settings.requireCharging}"

    // --- Background reliability diagnostics & OEM helpers (Android Doze + Xiaomi HyperOS) ---

    fun isIgnoringBatteryOptimizations(context: Context): Boolean {
        val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager ?: return false
        return pm.isIgnoringBatteryOptimizations(context.packageName)
    }

    fun canScheduleExactAlarms(context: Context): Boolean {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.S) return true
        val am = context.getSystemService(Context.ALARM_SERVICE) as? AlarmManager ?: return true
        return am.canScheduleExactAlarms()
    }

    fun isXiaomiOrHyperOs(): Boolean {
        val combined = "${Build.MANUFACTURER} ${Build.BRAND}".lowercase()
        return combined.contains("xiaomi") || combined.contains("redmi") || combined.contains("poco")
    }

    fun openBatteryOptimizationSettings(context: Context) {
        val direct = Intent(
            Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS,
            Uri.parse("package:${context.packageName}")
        ).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        val fallbackList = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        val appDetails = Intent(
            Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
            Uri.parse("package:${context.packageName}")
        ).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)

        runCatching { context.startActivity(direct) }
            .recoverCatching { context.startActivity(fallbackList) }
            .recoverCatching { context.startActivity(appDetails) }
    }

    fun openExactAlarmSettings(context: Context) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.S) return
        val intent = Intent(
            Settings.ACTION_REQUEST_SCHEDULE_EXACT_ALARM,
            Uri.parse("package:${context.packageName}")
        ).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        val appDetails = Intent(
            Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
            Uri.parse("package:${context.packageName}")
        ).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        runCatching { context.startActivity(intent) }
            .recoverCatching { context.startActivity(appDetails) }
    }

    fun openOemAutostartSettings(context: Context) {
        val candidates = listOf(
            Intent().setComponent(
                ComponentName(
                    "com.miui.securitycenter",
                    "com.miui.permcenter.autostart.AutoStartManagementActivity"
                )
            ),
            Intent().setComponent(
                ComponentName(
                    "com.miui.securitycenter",
                    "com.miui.powercenter.PowerHideModeActivity"
                )
            ),
            Intent(
                Settings.ACTION_APPLICATION_DETAILS_SETTINGS,
                Uri.parse("package:${context.packageName}")
            )
        )
        for (intent in candidates) {
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            val opened = runCatching { context.startActivity(intent) }.isSuccess
            if (opened) return
        }
    }
}
