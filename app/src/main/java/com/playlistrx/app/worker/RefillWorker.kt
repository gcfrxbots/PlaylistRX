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
import com.playlistrx.app.domain.RunRecord
import java.util.UUID

class RefillWorker(
    appContext: Context,
    params: WorkerParameters
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val app = applicationContext as PlaylistRxApp
        val settings = app.settingsRepository.getSettings()
        ensureChannels(applicationContext)

        val startedAt = System.currentTimeMillis()
        try {
            setForeground(createForegroundInfo("Preparing prescription…", 0))
        } catch (_: Exception) {
            // Best-effort foreground promotion on strict OEMs
        }

        return try {
            val result = app.processor.runFullPrescription(
                settings = settings,
                trigger = "Scheduled",
                onProgressUpdate = { p ->
                    val pct = (p.percent * 100).toInt().coerceIn(0, 100)
                    setForegroundAsync(createForegroundInfo(p.detail.ifBlank { p.stage }, pct))
                }
            )
            app.cacheRepository.saveRunResult(
                userProfile = result.userProfile,
                snapshots = result.snapshots,
                record = result.record,
                logs = result.logs
            )
            postCompletionNotification(
                title = "PlaylistRX Refill Complete",
                body = "${result.record.masterCount} Master · ${result.record.radioCount} Radio tracks refreshed"
            )
            RefillScheduler.scheduleNext(applicationContext, settings.schedule)
            Result.success()
        } catch (e: Exception) {
            val failRecord = RunRecord(
                id = UUID.randomUUID().toString(),
                startedAtEpochMs = startedAt,
                completedAtEpochMs = System.currentTimeMillis(),
                trigger = "Scheduled",
                success = false,
                errorMessage = e.message ?: "Unknown error"
            )
            app.cacheRepository.saveFailedRun(failRecord, listOf("Scheduled refill failed: ${e.message}"))
            postCompletionNotification(
                title = "PlaylistRX Refill Failed",
                body = e.message ?: "Tap to inspect logs and reconnect Spotify."
            )
            RefillScheduler.scheduleNext(applicationContext, settings.schedule)
            Result.failure()
        }
    }

    private fun createForegroundInfo(text: String, progressPercent: Int): ForegroundInfo {
        val notification = NotificationCompat.Builder(applicationContext, CHANNEL_PROGRESS)
            .setSmallIcon(R.drawable.ic_stat_rx)
            .setContentTitle("PlaylistRX is dispensing…")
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

    private fun postCompletionNotification(title: String, body: String) {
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
            .setContentText(body)
            .setStyle(NotificationCompat.BigTextStyle().bigText(body))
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
