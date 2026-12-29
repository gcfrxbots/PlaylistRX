package com.playlistrx.app.updater

import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import androidx.core.app.NotificationCompat
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.NetworkType
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import com.playlistrx.app.MainActivity
import com.playlistrx.app.PlaylistRxApp
import com.playlistrx.app.R
import com.playlistrx.app.worker.RefillWorker
import java.util.concurrent.TimeUnit

object UpdateScheduler {
    const val UNIQUE_WORK_NAME = "playlistrx_daily_update_check"

    fun schedule(context: Context) {
        val constraints = Constraints.Builder()
            .setRequiredNetworkType(NetworkType.CONNECTED)
            .setRequiresBatteryNotLow(true)
            .build()
        val request = PeriodicWorkRequestBuilder<UpdateCheckWorker>(
            12, TimeUnit.HOURS,
            2, TimeUnit.HOURS
        )
            .setConstraints(constraints)
            .addTag(UNIQUE_WORK_NAME)
            .build()
        WorkManager.getInstance(context.applicationContext).enqueueUniquePeriodicWork(
            UNIQUE_WORK_NAME,
            ExistingPeriodicWorkPolicy.KEEP,
            request
        )
    }

    fun cancel(context: Context) {
        WorkManager.getInstance(context.applicationContext).cancelUniqueWork(UNIQUE_WORK_NAME)
    }
}

class UpdateCheckWorker(
    appContext: Context,
    params: WorkerParameters
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val app = applicationContext as? PlaylistRxApp ?: return Result.success()
        val manager = app.updateManager
        if (!manager.uiState.value.autoCheckEnabled) {
            UpdateScheduler.cancel(applicationContext)
            return Result.success()
        }

        RefillWorker.ensureChannels(applicationContext)
        val manifest = manager.checkForUpdates(silent = true).getOrNull() ?: return Result.success()
        val state = manager.uiState.value

        if (state.updateAvailable && !state.isDowngrade && manager.shouldNotifyForManifest(manifest)) {
            val remote = manifest.app ?: return Result.success()
            val nm = applicationContext.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            val intent = Intent(applicationContext, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TOP
                putExtra("open_updates", true)
            }
            val pi = PendingIntent.getActivity(
                applicationContext,
                2001,
                intent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
            )
            val notification = NotificationCompat.Builder(applicationContext, RefillWorker.CHANNEL_UPDATES)
                .setSmallIcon(R.drawable.ic_stat_rx)
                .setContentTitle("PlaylistRX v${remote.versionName} Available")
                .setContentText(
                    remote.notes.ifBlank { "Tap to download and install the latest PlaylistRX update." }
                )
                .setAutoCancel(true)
                .setContentIntent(pi)
                .build()
            nm.notify(RefillWorker.NOTIF_UPDATE_ID, notification)
            manager.recordNotifiedManifest(manifest)
        }
        return Result.success()
    }
}
