package com.playlistrx.app.worker

import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import androidx.core.app.NotificationCompat
import androidx.work.CoroutineWorker
import androidx.work.ForegroundInfo
import androidx.work.WorkerParameters
import com.playlistrx.app.MainActivity
import com.playlistrx.app.PlaylistRxApp
import com.playlistrx.app.R
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.ProcessingResult
import com.playlistrx.app.domain.RunRecord
import com.playlistrx.app.domain.WeightCalculator
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.UUID

class RefillWorker(
    appContext: Context,
    params: WorkerParameters
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val app = applicationContext as PlaylistRxApp
        val settings = app.settingsRepository.getSettings()
        val cache = app.cacheRepository.load()
        ensureChannels(applicationContext)

        if (app.processor.progress.value.isRunning) {
            return Result.success()
        }

        // Prevent double-running when both AlarmManager and the backup WorkManager job wake up
        val lastScheduledOk = cache.runHistory.firstOrNull {
            it.success && it.trigger.equals("Scheduled", ignoreCase = true)
        }?.completedAtEpochMs ?: 0L
        if (lastScheduledOk > 0L && System.currentTimeMillis() - lastScheduledOk < DUPLICATE_GUARD_MS) {
            RefillScheduler.scheduleNext(applicationContext, settings.schedule)
            return Result.success()
        }

        val startedAt = System.currentTimeMillis()
        var lastStage = ""
        var lastNotifyMs = 0L

        val foregroundActive = runCatching {
            setForeground(createForegroundInfo("Starting playlist update…", 0))
            true
        }.getOrDefault(false)

        return try {
            val result = app.processor.runFullPrescription(
                settings = settings,
                trigger = "Scheduled",
                onProgressUpdate = { p ->
                    if (!foregroundActive) return@runFullPrescription
                    val now = System.currentTimeMillis()
                    if (p.stage != lastStage || now - lastNotifyMs >= PROGRESS_NOTIFY_THROTTLE_MS) {
                        lastStage = p.stage
                        lastNotifyMs = now
                        val pct = (p.percent * 100).toInt().coerceIn(0, 100)
                        runCatching {
                            setForegroundAsync(createForegroundInfo(p.detail.ifBlank { p.stage }, pct))
                        }
                    }
                }
            )
            app.cacheRepository.saveRunResult(
                userProfile = result.userProfile,
                snapshots = result.snapshots,
                record = result.record,
                logs = result.logs
            )
            val (summary, report) = buildSuccessReport(result)
            postCompletionNotification(
                title = "PlaylistRX Automatic Run Complete",
                summary = summary,
                expandedBody = report
            )
            RefillScheduler.scheduleNext(applicationContext, settings.schedule)
            Result.success()
        } catch (e: Exception) {
            val durationSec = ((System.currentTimeMillis() - startedAt) / 1000L).coerceAtLeast(1L)
            val capturedLogs = app.processor.progress.value.logs
            val failStamp = LocalDateTime.now().format(LOG_TIME_FORMAT)
            val failLogs = if (capturedLogs.isNotEmpty()) {
                capturedLogs + "[$failStamp] Scheduled run failed: ${e.message}"
            } else {
                listOf("[$failStamp] Scheduled run failed: ${e.message}")
            }
            val failRecord = RunRecord(
                id = UUID.randomUUID().toString(),
                startedAtEpochMs = startedAt,
                completedAtEpochMs = System.currentTimeMillis(),
                trigger = "Scheduled",
                success = false,
                apiCalls = app.apiClient.apiCallCount,
                errorMessage = e.message ?: "Unknown error"
            )
            app.cacheRepository.saveFailedRun(failRecord, failLogs)
            val (summary, report) = buildFailureReport(
                stage = app.processor.progress.value.stage.ifBlank { "Unknown" },
                errorMessage = e.message ?: "Unexpected error",
                durationSec = durationSec
            )
            postCompletionNotification(
                title = "PlaylistRX Automatic Run Failed",
                summary = summary,
                expandedBody = report
            )
            RefillScheduler.scheduleNext(applicationContext, settings.schedule)
            Result.failure()
        }
    }

    private fun createForegroundInfo(text: String, progressPercent: Int): ForegroundInfo {
        val notification = NotificationCompat.Builder(applicationContext, CHANNEL_PROGRESS)
            .setSmallIcon(R.drawable.ic_stat_rx)
            .setContentTitle("PlaylistRX is updating playlists…")
            .setContentText(text)
            .setProgress(100, progressPercent, progressPercent == 0)
            .setOngoing(true)
            .setSilent(true)
            .build()

        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            ForegroundInfo(NOTIF_PROGRESS_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        } else {
            ForegroundInfo(NOTIF_PROGRESS_ID, notification)
        }
    }

    private fun postCompletionNotification(title: String, summary: String, expandedBody: String) {
        val manager = applicationContext.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        val intent = Intent(applicationContext, MainActivity::class.java).apply {
            flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TOP
        }
        val pi = PendingIntent.getActivity(
            applicationContext,
            1001,
            intent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val notification = NotificationCompat.Builder(applicationContext, CHANNEL_STATUS)
            .setSmallIcon(R.drawable.ic_stat_rx)
            .setContentTitle(title)
            .setContentText(summary)
            .setStyle(NotificationCompat.BigTextStyle().bigText(expandedBody))
            .setAutoCancel(true)
            .setContentIntent(pi)
            .build()
        manager.notify(NOTIF_STATUS_ID, notification)
    }

    companion object {
        const val CHANNEL_PROGRESS = "playlistrx_refill_progress"
        const val CHANNEL_STATUS = "playlistrx_refill_status"
        const val CHANNEL_UPDATES = "playlistrx_updates"
        const val NOTIF_PROGRESS_ID = 4101
        const val NOTIF_STATUS_ID = 4102
        const val NOTIF_UPDATE_ID = 4103

        private const val PROGRESS_NOTIFY_THROTTLE_MS = 400L
        private const val DUPLICATE_GUARD_MS = 10L * 60L * 1000L
        private val LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("MM/dd h:mm:ss a")

        /**
         * Builds the compact summary line and expandable multi-line report for a successful scheduled run.
         */
        fun buildSuccessReport(result: ProcessingResult): Pair<String, String> {
            val rec = result.record
            val durationSec = ((rec.completedAtEpochMs - rec.startedAtEpochMs) / 1000L).coerceAtLeast(1L)
            val master = result.snapshots[ManagedPlaylistRole.MASTER.name]
            val radio = result.snapshots[ManagedPlaylistRole.RADIO.name]
            val tooMuch = result.snapshots[ManagedPlaylistRole.TOO_MUCH.name]

            val summary = "${rec.masterCount} Master · ${rec.radioCount} Radio · ${durationSec}s (${rec.apiCalls} API calls)"
            val lines = mutableListOf<String>()
            lines += buildString {
                append("Master: ${rec.masterCount} songs")
                if (master != null) {
                    append(" (avg wt ${WeightCalculator.trimNum(master.averageWeight)}")
                    val rej = master.visibleRejectedTracks.size
                    if (rej > 0) append(", $rej rejected")
                    append(")")
                }
            }
            lines += buildString {
                append("Radio: ${rec.radioCount} songs")
                if (radio != null) {
                    append(" (avg wt ${WeightCalculator.trimNum(radio.averageWeight)}")
                    val rej = radio.visibleRejectedTracks.size
                    if (rej > 0) append(", $rej rejected")
                    append(")")
                }
            }
            lines += buildString {
                append("Songs I Hear Too Much: ${rec.tooMuchCount} songs")
                val blCount = tooMuch?.artistFatigue?.count { it.isBlacklisted } ?: rec.blacklistedArtistCount
                if (blCount > 0) append(" · $blCount blacklisted artists")
            }
            lines += "Finished in ${durationSec}s · ${rec.apiCalls} Spotify API calls"
            if (rec.warnings.isNotEmpty()) {
                lines += "Warnings (${rec.warnings.size}): ${rec.warnings.first()}"
            }
            return summary to lines.joinToString("\n")
        }

        /**
         * Builds the compact summary line and expandable report for a failed scheduled run.
         */
        fun buildFailureReport(stage: String, errorMessage: String, durationSec: Long): Pair<String, String> {
            val summary = "Failed during $stage: $errorMessage"
            val report = buildString {
                append("Stage: $stage\n")
                append("Error: $errorMessage\n")
                append("Elapsed: ${durationSec}s\n")
                append("Tap to inspect run logs.")
            }
            return summary to report
        }

        fun ensureChannels(context: Context) {
            val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            manager.createNotificationChannel(
                NotificationChannel(
                    CHANNEL_PROGRESS,
                    context.getString(R.string.channel_refill_progress_name),
                    NotificationManager.IMPORTANCE_LOW
                ).apply {
                    description = context.getString(R.string.channel_refill_progress_desc)
                }
            )
            manager.createNotificationChannel(
                NotificationChannel(
                    CHANNEL_STATUS,
                    context.getString(R.string.channel_refill_status_name),
                    NotificationManager.IMPORTANCE_DEFAULT
                ).apply {
                    description = context.getString(R.string.channel_refill_status_desc)
                }
            )
            manager.createNotificationChannel(
                NotificationChannel(
                    CHANNEL_UPDATES,
                    context.getString(R.string.channel_updates_name),
                    NotificationManager.IMPORTANCE_DEFAULT
                ).apply {
                    description = context.getString(R.string.channel_updates_desc)
                }
            )
        }
    }
}
