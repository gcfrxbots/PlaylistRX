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
        val action = intent.action ?: return
        if (action !in SUPPORTED_ACTIONS) return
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

    companion object {
        private val SUPPORTED_ACTIONS = setOf(
            Intent.ACTION_BOOT_COMPLETED,
            Intent.ACTION_MY_PACKAGE_REPLACED,
            Intent.ACTION_TIME_CHANGED,
            Intent.ACTION_TIMEZONE_CHANGED
        )
    }
}
