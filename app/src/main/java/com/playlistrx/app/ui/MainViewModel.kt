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
import com.playlistrx.app.updater.UpdateUiState
import com.playlistrx.app.worker.RefillScheduler
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch
import java.util.UUID

class MainViewModel(application: Application) : AndroidViewModel(application) {

    private val app = application as PlaylistRxApp

    val isAuthenticated: StateFlow<Boolean> = app.authManager.isAuthenticatedFlow
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), false)

    private val _settingsLoaded = MutableStateFlow(false)
    val settingsLoaded: StateFlow<Boolean> = _settingsLoaded.asStateFlow()

    val settings: StateFlow<AppSettings> = app.settingsRepository.settingsFlow
        .onEach { _settingsLoaded.value = true }
        .stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), AppSettings())

    val cache: StateFlow<AppCacheState> = app.cacheRepository.state
    val processing: StateFlow<ProcessingProgress> = app.processor.progress
    val updateState: StateFlow<UpdateUiState> = app.updateManager.uiState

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
                app.updateManager.checkIfStale()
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

    fun markInitialSetupCompleted() {
        updateSettings { it.copy(initialSetupCompleted = true) }
    }

    fun updateSettings(transform: (AppSettings) -> AppSettings) {
        viewModelScope.launch {
            val prev = app.settingsRepository.getSettings()
            val updated = app.settingsRepository.updateSettings(transform)
            if (prev.schedule != updated.schedule) {
                RefillScheduler.scheduleNext(app, updated.schedule)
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
                    "Updated ${result.record.masterCount} Master · ${result.record.radioCount} Radio tracks"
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
                _bannerMessage.value = "Run failed: ${e.message}"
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
                    PlaylistSummaryOption("special_liked", "Liked Songs", 0, isSpecial = true)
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
                        description = role.playlistDescription,
                        guard = guard
                    )
                    val bytes = app.loadCoverBytes(role) ?: continue
                    app.apiClient.uploadManagedPlaylistCover(id, bytes, guard)
                    applied++
                }
                for (custom in s.customPlaylists) {
                    val name = custom.displayName()
                    val id = app.apiClient.getOrCreateCustomManagedPlaylist(
                        customId = custom.id,
                        name = name,
                        description = custom.description,
                        guard = guard
                    )
                    val bytes = app.loadCustomCoverBytes(custom.coverId, name) ?: continue
                    app.apiClient.uploadManagedPlaylistCover(id, bytes, guard)
                    applied++
                }
                _bannerMessage.value = "Applied custom cover icons to $applied [RX] playlists!"
            } catch (e: Exception) {
                _bannerMessage.value = "Cover upload failed: ${e.message}"
            }
        }
    }

    fun checkForUpdatesIfStale() {
        viewModelScope.launch {
            app.updateManager.checkIfStale()
        }
    }

    fun refreshUpdatePermissions() {
        app.updateManager.refreshPermissionState()
    }

    fun selectUpdateBranch(branch: String) {
        viewModelScope.launch {
            app.updateManager.setBranch(branch)
        }
    }

    fun setAutoCheckUpdates(enabled: Boolean) {
        app.updateManager.setAutoCheckEnabled(enabled)
    }

    fun checkForUpdatesNow() {
        viewModelScope.launch {
            app.updateManager.checkForUpdates(silent = false)
        }
    }

    fun downloadAndInstallUpdate(activityContext: android.content.Context) {
        viewModelScope.launch {
            app.updateManager.downloadAndInstallUpdate(activityContext)
        }
    }

    fun openUnknownSourcesSettings(activityContext: android.content.Context) {
        app.updateManager.openUnknownSourcesSettings(activityContext)
    }

    fun exportConfigJson(): String = app.settingsRepository.exportToJson(settings.value)

    fun importConfigJson(rawJson: String): Boolean {
        return try {
            val imported = app.settingsRepository.importFromJson(rawJson, settings.value)
            viewModelScope.launch {
                app.settingsRepository.saveSettings(imported)
                RefillScheduler.scheduleNext(app, imported.schedule)
            }
            _bannerMessage.value = "Imported configuration successfully."
            true
        } catch (e: Exception) {
            _bannerMessage.value = "Invalid JSON config: ${e.message}"
            false
        }
    }
}
