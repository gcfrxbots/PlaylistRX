package com.playlistrx.app

import android.app.Application
import com.playlistrx.app.data.spotify.SpotifyApiClient
import com.playlistrx.app.data.spotify.SpotifyAuthManager
import com.playlistrx.app.data.storage.CacheRepository
import com.playlistrx.app.data.storage.SecureTokenStore
import com.playlistrx.app.data.storage.SettingsRepository
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistProcessor
import com.playlistrx.app.updater.GitHubUpdateManager
import com.playlistrx.app.updater.UpdateScheduler
import com.playlistrx.app.util.CustomCoverRenderer
import com.playlistrx.app.worker.RefillScheduler
import com.playlistrx.app.worker.RefillWorker
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch

class PlaylistRxApp : Application() {

    private val appScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    lateinit var tokenStore: SecureTokenStore
        private set
    lateinit var settingsRepository: SettingsRepository
        private set
    lateinit var cacheRepository: CacheRepository
        private set
    lateinit var authManager: SpotifyAuthManager
        private set
    lateinit var apiClient: SpotifyApiClient
        private set
    lateinit var processor: PlaylistProcessor
        private set
    lateinit var updateManager: GitHubUpdateManager
        private set

    override fun onCreate() {
        super.onCreate()
        RefillWorker.ensureChannels(this)

        tokenStore = SecureTokenStore(this)
        settingsRepository = SettingsRepository(this)
        cacheRepository = CacheRepository(this)
        authManager = SpotifyAuthManager(this, tokenStore)
        apiClient = SpotifyApiClient(
            authManager = authManager,
            clientIdProvider = { settingsRepository.getSettings().spotifyClientId },
            cacheDir = filesDir
        )
        processor = PlaylistProcessor(
            gateway = apiClient,
            coverProvider = ::loadCoverBytes,
            customCoverProvider = { coverId, name -> loadCustomCoverBytes(coverId, name) }
        )
        updateManager = GitHubUpdateManager(this)

        appScope.launch {
            val loadedCache = cacheRepository.load()
            val settings = settingsRepository.getSettings()
            val lastRunMs = loadedCache.runHistory.firstOrNull { it.success }?.completedAtEpochMs ?: 0L
            RefillScheduler.ensureScheduled(this@PlaylistRxApp, settings.schedule, lastRunMs)
            if (updateManager.uiState.value.autoCheckEnabled) {
                UpdateScheduler.schedule(this@PlaylistRxApp)
            }
        }
    }

    fun loadCoverBytes(role: ManagedPlaylistRole): ByteArray? = runCatching {
        assets.open(role.coverAssetPath).use { it.readBytes() }
    }.getOrNull()

    fun loadCustomCoverBytes(coverId: String, playlistName: String? = null): ByteArray? = runCatching {
        val raw = assets.open("covers/$coverId.jpg").use { it.readBytes() }
        if (playlistName != null) {
            runCatching { CustomCoverRenderer.renderWithPlaylistName(raw, playlistName) }.getOrDefault(raw)
        } else {
            raw
        }
    }.getOrNull()
}
