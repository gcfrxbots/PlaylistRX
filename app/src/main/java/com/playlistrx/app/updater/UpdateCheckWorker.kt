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
import com.playlistrx.app.domain.UpdateSettings
import com.playlistrx.app.worker.RefillWorker
import java.util.concurrent.TimeUnit

object UpdateScheduler {
    const val UNIQUE_WORK_NAME = "playlistrx_daily_update_check"

    fun schedule(context: Context, settings: UpdateSettings) {
        val wm = WorkManager.getInstance(context)
        if (!settings.autoCheckDaily) {
            wm.cancelUniqueWork(UNIQUE_WORK_NAME)
            return
        }
        val constraints = Constraints.Builder()
            .setRequiredNetworkType(NetworkType.CONNECTED)
            .build()
        val request = PeriodicWorkRequestBuilder<UpdateCheckWorker>(24, TimeUnit.HOURS)
            .setConstraints(constraints)
            .addTag(UNIQUE_WORK_NAME)
            .build()
        wm.enqueueUniquePeriodicWork(
            UNIQUE_WORK_NAME,
            ExistingPeriodicWorkPolicy.KEEP,
            request
        )
    }
}

class UpdateCheckWorker(
    appContext: Context,
    params: WorkerParameters
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val app = applicationContext as PlaylistRxApp
        val settings = app.settingsRepository.getSettings()
        if (!settings.updates.autoCheckDaily) return Result.success()

        RefillWorker.ensureChannels(applicationContext)
        val result = app.updateManager.checkForUpdate(settings.updates, silentIfCurrent = true)
        app.settingsRepository.updateSettings {
            it.copy(updates = it.updates.copy(lastCheckedEpochMs = System.currentTimeMillis()))
        }

        if (result is UpdateCheckResult.Available &&
            result.remote.versionCode != settings.updates.skippedVersionCode
        ) {
            val manager = applicationContext.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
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
                .setContentTitle("PlaylistRX v${result.remote.versionName} Available")
                .setContentText(
                    result.remote.releaseNotes.ifBlank { "Tap to download and install the latest PlaylistRX update." }
                )
                .setAutoCancel(true)
                .setContentIntent(pi)
                .build()
            manager.notify(RefillWorker.NOTIF_UPDATE_ID, notification)
        }
        return Result.success()
    }
}
