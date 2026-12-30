package com.playlistrx.app.worker

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import com.playlistrx.app.PlaylistRxApp
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch

/**
 * Wake-up receiver fired by AlarmManager at the user's scheduled run time (e.g., 3:00 AM).
 * Immediately hands work off to WorkManager so background execution stays reliable on Doze & HyperOS.
 */
class ScheduledRefillAlarmReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        val pending = goAsync()
        CoroutineScope(Dispatchers.IO).launch {
            try {
                val app = context.applicationContext as PlaylistRxApp
                val settings = app.settingsRepository.getSettings()
                if (settings.schedule.enabled) {
                    RefillScheduler.enqueueImmediateScheduledRun(context, settings.schedule)
                }
            } finally {
                pending.finish()
            }
        }
    }
}
