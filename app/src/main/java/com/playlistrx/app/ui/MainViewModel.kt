package com.playlistrx.app.ui

import android.app.Application
import android.net.Uri
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.viewModelScope
import com.playlistrx.app.PlaylistRxApp
import com.playlistrx.app.data.spotify.ManagedPlaylistGuard
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.ProcessingProgress
import com.playlistrx.app.domain.RunRecord
import com.playlistrx.app.updater.RemoteVersionInfo
import com.playlistrx.app.updater.UpdateCheckResult
import com.playlistrx.app.updater.UpdateScheduler
import com.playlistrx.app.worker.RefillScheduler
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import java.util.UUID

class MainViewModel(application: Application) : AndroidViewModel(application) {

    private val app = application as PlaylistRxApp

    val isAuthenticated: StateFlow<Boolean> = app.authManager.isAuthenticatedFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), false)

    val settings: StateFlow<AppSettings> = app.settingsRepository.settingsFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), AppSettings())

    val cache: StateFlow<AppCacheState> = app.cacheRepository.state
    val processing: StateFlow<ProcessingProgress> = app.processor.progress
    val updateState: StateFlow<UpdateCheckResult> = app.updateManager.state

    private val _authError = MutableStateFlow<String?>(null)
    val authError: StateFlow<String?> = _authError.asStateFlow()

    private val _authBusy = MutableStateFlow(false)
    val authBusy: StateFlow<Boolean> = _authBusy.asStateFlow()

    private val _bannerMessage = MutableStateFlow<String?>(null)
    val bannerMessage: StateFlow<String?> = _bannerMessage.asStateFlow()

    private val _isSyncing = MutableStateFlow(false)
    val isSyncing: StateFlow<Boolean> = _isSyncing.asStateFlow()

    private val _availablePlaylists = MutableStateFlow<List<PlaylistSummaryOption>>(emptyList())
    val availablePlaylists: StateFlow<List<PlaylistSummaryOption>> = _availablePlaylists.asStateFlow()

    private val _loadingPlaylists = MutableStateFlow(false)
    val loadingPlaylists: StateFlow<Boolean> = _loadingPlaylists.asStateFlow()

    fun clearBanner() {
        _bannerMessage.value = null
    }

    fun clearAuthError() {
        _authError.value = null
    }

    fun startSpotifyLogin(clientId: String, redirectUri: String) {
        viewModelScope.launch {
            _authError.value = null
            _authBusy.value = true
            try {
                app.settingsRepository.updateSettings {
                    it.copy(
                        spotifyClientId = clientId.trim(),
                        spotifyRedirectUri = redirectUri.trim()
                    )
                }
                app.authManager.startLogin(clientId, redirectUri)
            } catch (e: Exception) {
                _authError.value = e.message ?: "Failed to launch Spotify login."
            } finally {
                _authBusy.value = false
            }
        }
    }

    fun handleAuthRedirect(uri: Uri) {
        viewModelScope.launch {
            _authError.value = null
            _authBusy.value = true
            try {
                app.authManager.handleRedirectUri(uri)
                val profile = app.apiClient.getCurrentUser()
                app.cacheRepository.saveUserProfile(profile)
                syncCurrentPlaylists()
                // Also run a quiet update check on login
                val currentSettings = app.settingsRepository.getSettings()
                if (currentSettings.updates.autoCheckDaily) {
                    app.updateManager.checkForUpdate(currentSettings.updates, silentIfCurrent = true)
                }
            } catch (e: Exception) {
                _authError.value = e.message ?: "Spotify login failed."
            } finally {
                _authBusy.value = false
            }
        }
    }

    fun logout() {
        viewModelScope.launch {
            app.authManager.logout()
            app.cacheRepository.clear()
            _availablePlaylists.value = emptyList()
            _bannerMessage.value = "Signed out of Spotify."
        }
    }

    fun updateSettings(transform: (AppSettings) -> AppSettings) {
        viewModelScope.launch {
            val prev = app.settingsRepository.getSettings()
            val updated = app.settingsRepository.updateSettings(transform)
            if (prev.schedule != updated.schedule) {
                RefillScheduler.scheduleNext(app, updated.schedule)
            }
            if (prev.updates.autoCheckDaily != updated.updates.autoCheckDaily) {
                UpdateScheduler.schedule(app, updated.updates)
            }
        }
    }

    fun runPrescriptionNow() {
        if (processing.value.isRunning) return
        viewModelScope.launch {
            val startedAt = System.currentTimeMillis()
            val currentSettings = app.settingsRepository.getSettings()
            try {
                val result = app.processor.runFullPrescription(
                    settings = currentSettings,
                    trigger = "Manual"
                )
                app.cacheRepository.saveRunResult(
                    userProfile = result.userProfile,
                    snapshots = result.snapshots,
                    record = result.record,
                    logs = result.logs
                )
                _bannerMessage.value =
                    "Dispensed ${result.record.masterCount} Master · ${result.record.radioCount} Radio tracks"
            } catch (e: Exception) {
                val failRecord = RunRecord(
                    id = UUID.randomUUID().toString(),
                    startedAtEpochMs = startedAt,
                    completedAtEpochMs = System.currentTimeMillis(),
                    trigger = "Manual",
                    success = false,
                    errorMessage = e.message ?: "Unknown error"
                )
                app.cacheRepository.saveFailedRun(failRecord, processing.value.logs)
                _bannerMessage.value = "Refill failed: ${e.message}"
            }
        }
    }

    fun syncCurrentPlaylists() {
        if (_isSyncing.value || processing.value.isRunning) return
        viewModelScope.launch {
            _isSyncing.value = true
            try {
                val currentSettings = app.settingsRepository.getSettings()
                val (profile, snapshots, logs) = app.processor.syncCurrentPlaylists(currentSettings)
                app.cacheRepository.saveSync(profile, snapshots, logs)
            } catch (e: Exception) {
                _bannerMessage.value = "Sync failed: ${e.message}"
            } finally {
                _isSyncing.value = false
            }
        }
    }

    fun loadUserPlaylistsForPicker() {
        viewModelScope.launch {
            _loadingPlaylists.value = true
            try {
                val fetched = app.apiClient.getAllUserPlaylists()
                    .filterNot { it.name.startsWith("[RX]") }
                    .sortedBy { it.name.lowercase() }
                val special = listOf(
                    PlaylistSummaryOption("special_liked", "Liked Songs", 0, isSpecial = true),
                    PlaylistSummaryOption("special_dw", "Discover Weekly", 0, isSpecial = true)
                )
                _availablePlaylists.value = special + fetched
            } catch (e: Exception) {
                _bannerMessage.value = "Could not load Spotify playlists: ${e.message}"
            } finally {
                _loadingPlaylists.value = false
            }
        }
    }

    fun reapplyPlaylistCoversNow() {
        viewModelScope.launch {
            try {
                val s = app.settingsRepository.getSettings()
                val user = app.apiClient.getCurrentUser()
                val guard = ManagedPlaylistGuard(user.id)
                var applied = 0
                for (role in ManagedPlaylistRole.entries) {
                    val name = s.global.playlistNameFor(role)
                    val id = app.apiClient.getOrCreateManagedPlaylist(
                        role = role,
                        name = name,
                        description = if (role == ManagedPlaylistRole.TOO_MUCH) {
                            "Songs I Hear Too Much - curated by you"
                        } else {
                            "Managed by PlaylistRX"
                        },
                        guard = guard
                    )
                    val bytes = app.loadCoverBytes(role) ?: continue
                    app.apiClient.uploadManagedPlaylistCover(id, bytes, guard)
                    applied++
                }
                _bannerMessage.value = "Applied cute cover icons to $applied [RX] playlists!"
            } catch (e: Exception) {
                _bannerMessage.value = "Cover upload failed: ${e.message}"
            }
        }
    }

    private var didStartupUpdateCheck = false

    fun checkForUpdatesSilentlyOnLaunch() {
        if (didStartupUpdateCheck) return
        didStartupUpdateCheck = true
        viewModelScope.launch {
            val s = app.settingsRepository.getSettings()
            if (s.updates.autoCheckDaily) {
                app.updateManager.checkForUpdate(s.updates, silentIfCurrent = true)
                app.settingsRepository.updateSettings {
                    it.copy(updates = it.updates.copy(lastCheckedEpochMs = System.currentTimeMillis()))
                }
            }
        }
    }

    fun checkForUpdatesNow() {
        viewModelScope.launch {
            val s = app.settingsRepository.getSettings()
            val result = app.updateManager.checkForUpdate(s.updates, silentIfCurrent = false)
            app.settingsRepository.updateSettings {
                it.copy(updates = it.updates.copy(lastCheckedEpochMs = System.currentTimeMillis()))
            }
            if (result is UpdateCheckResult.UpToDate) {
                _bannerMessage.value = "You're up to date (v${result.currentVersion})."
            }
        }
    }

    fun downloadAndInstallUpdate(remote: RemoteVersionInfo) {
        viewModelScope.launch {
            val res = app.updateManager.downloadUpdate(remote)
            if (res is UpdateCheckResult.ReadyToInstall) {
                val launched = app.updateManager.installApk(res.apkFile)
                if (!launched) {
                    _bannerMessage.value = "Allow 'Install unknown apps' for PlaylistRX, then tap Install again."
                }
            }
        }
    }

    fun installReadyApk() {
        val current = app.updateManager.state.value
        if (current is UpdateCheckResult.ReadyToInstall) {
            app.updateManager.installApk(current.apkFile)
        }
    }

    fun exportConfigJson(): String = app.settingsRepository.exportToJson(settings.value)

    fun importConfigJson(rawJson: String): Boolean {
        return try {
            val imported = app.settingsRepository.importFromJson(rawJson, settings.value)
            viewModelScope.launch {
                app.settingsRepository.saveSettings(imported)
                RefillScheduler.scheduleNext(app, imported.schedule)
                UpdateScheduler.schedule(app, imported.updates)
            }
            _bannerMessage.value = "Imported configuration successfully."
            true
        } catch (e: Exception) {
            _bannerMessage.value = "Invalid JSON config: ${e.message}"
            false
        }
    }
}
