package com.playlistrx.app.worker

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import com.playlistrx.app.PlaylistRxApp
import com.playlistrx.app.updater.UpdateScheduler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch

class BootCompletedReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != Intent.ACTION_BOOT_COMPLETED) return
        val pending = goAsync()
        CoroutineScope(Dispatchers.IO).launch {
            try {
                val app = context.applicationContext as PlaylistRxApp
                val settings = app.settingsRepository.getSettings()
                RefillScheduler.scheduleNext(context, settings.schedule)
                if (app.updateManager.uiState.value.autoCheckEnabled) {
                    UpdateScheduler.schedule(context)
                }
            } finally {
                pending.finish()
            }
        }
    }
}
