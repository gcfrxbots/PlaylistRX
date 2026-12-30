package com.playlistrx.app.data.storage

import android.content.Context
import androidx.datastore.core.DataStore
import androidx.datastore.preferences.core.Preferences
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.stringPreferencesKey
import androidx.datastore.preferences.preferencesDataStore
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.GlobalSettings
import com.playlistrx.app.domain.MasterPlaylistSettings
import com.playlistrx.app.domain.PlaylistSnapshot
import com.playlistrx.app.domain.RadioPlaylistSettings
import com.playlistrx.app.domain.RunRecord
import com.playlistrx.app.domain.SpotifyUserProfile
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.floatOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.File

private val Context.settingsDataStore: DataStore<Preferences> by preferencesDataStore(name = "playlistrx_settings")

class SettingsRepository(private val context: Context) {

    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
        prettyPrint = true
    }

    private val keyAppSettings = stringPreferencesKey("app_settings_json_v1")

    val settingsFlow: Flow<AppSettings> = context.settingsDataStore.data.map { prefs ->
        val raw = prefs[keyAppSettings]
        if (raw.isNullOrBlank()) AppSettings()
        else runCatching { json.decodeFromString<AppSettings>(raw) }.getOrDefault(AppSettings())
    }

    suspend fun getSettings(): AppSettings = settingsFlow.first()

    suspend fun saveSettings(settings: AppSettings) {
        val raw = json.encodeToString(settings)
        context.settingsDataStore.edit { it[keyAppSettings] = raw }
    }

    suspend fun updateSettings(transform: (AppSettings) -> AppSettings): AppSettings {
        var updated = AppSettings()
        context.settingsDataStore.edit { prefs ->
            val current = prefs[keyAppSettings]?.let {
                runCatching { json.decodeFromString<AppSettings>(it) }.getOrNull()
            } ?: AppSettings()
            updated = transform(current)
            prefs[keyAppSettings] = json.encodeToString(updated)
        }
        return updated
    }

    fun exportToJson(settings: AppSettings): String = json.encodeToString(settings)

    /**
     * Supports importing either native PlaylistRX Android JSON or legacy Python config.json
     * (including both "masterSongs" and "MasterSongs").
     */
    fun importFromJson(rawJson: String, current: AppSettings): AppSettings {
        // First try full native schema
        val native = runCatching { json.decodeFromString<AppSettings>(rawJson) }.getOrNull()
        if (native != null && rawJson.contains("\"global\"")) {
            return native
        }

        // Fall back to legacy Python config.json keys
        val obj = json.parseToJsonElement(rawJson).jsonObject
        val clientId = obj.stringOrNull("clientId")?.takeIf { it.isNotBlank() } ?: current.spotifyClientId
        val redirectUri = obj.stringOrNull("redirectUri")?.takeIf { it.isNotBlank() } ?: current.spotifyRedirectUri
        val playlists = obj.stringListOrNull("playlistsToInclude") ?: current.global.playlistsToInclude
        val excluded = obj.stringListOrNull("excludedWords") ?: current.global.excludedWords
        val weightMod = obj.floatOrNull("weightModifier") ?: current.global.weightModifier
        val numRadioArtists = obj.intOrNull("numberOfRadioArtists") ?: current.radio.numberOfRadioArtists
        val radioArtistSongs = obj.intOrNull("radioArtistSongs") ?: current.radio.radioArtistSongs
        val removeRadioByWeight = obj.boolOrNull("removeRadioSongsByWeight") ?: current.radio.removeRadioSongsByWeight
        val includeRadioInMaster = obj.boolOrNull("includeRadioInMaster") ?: current.master.includeRadioInMaster
        val includeDwInRadio = obj.boolOrNull("includeDiscoverWeeklyInRadio") ?: current.radio.includeDiscoverWeeklyInRadio
        val artistTooMuch = obj.boolOrNull("artistIHearTooMuch") ?: current.global.artistIHearTooMuchEnabled
        val artistBlacklist = obj.boolOrNull("artistBlacklist") ?: current.global.artistBlacklistEnabled
        val masterSongs = obj.intOrNull("masterSongs") ?: obj.intOrNull("MasterSongs") ?: current.master.masterSongsLimit

        return current.copy(
            spotifyClientId = clientId,
            spotifyRedirectUri = redirectUri,
            global = current.global.copy(
                playlistsToInclude = playlists,
                weightModifier = weightMod,
                artistIHearTooMuchEnabled = artistTooMuch,
                artistBlacklistEnabled = artistBlacklist,
                excludedWords = excluded
            ),
            master = current.master.copy(
                masterSongsLimit = masterSongs,
                includeRadioInMaster = includeRadioInMaster
            ),
            radio = current.radio.copy(
                numberOfRadioArtists = numRadioArtists,
                radioArtistSongs = radioArtistSongs,
                removeRadioSongsByWeight = removeRadioByWeight,
                includeDiscoverWeeklyInRadio = includeDwInRadio
            )
        )
    }

    private fun JsonObject.stringOrNull(key: String) = this[key]?.jsonPrimitive?.content
    private fun JsonObject.floatOrNull(key: String) = this[key]?.jsonPrimitive?.floatOrNull
    private fun JsonObject.intOrNull(key: String) = this[key]?.jsonPrimitive?.intOrNull
    private fun JsonObject.boolOrNull(key: String) = this[key]?.jsonPrimitive?.booleanOrNull
    private fun JsonObject.stringListOrNull(key: String) =
        this[key]?.jsonArray?.mapNotNull { it.jsonPrimitive.content }
}

/**
 * Lightweight JSON file cache for playlist snapshots, Spotify profile, logs, and run history.
 */
class CacheRepository(private val context: Context) {

    private val json = Json {
        ignoreUnknownKeys = true
        encodeDefaults = true
    }

    private val cacheFile: File
        get() = File(context.filesDir, "playlistrx_cache_v1.json")

    private val _state = MutableStateFlow(AppCacheState())
    val state: StateFlow<AppCacheState> = _state.asStateFlow()

    suspend fun load(): AppCacheState = withContext(Dispatchers.IO) {
        val loaded = if (cacheFile.exists()) {
            runCatching {
                json.decodeFromString<AppCacheState>(cacheFile.readText(Charsets.UTF_8))
            }.getOrDefault(AppCacheState())
        } else {
            AppCacheState()
        }
        _state.value = loaded
        loaded
    }

    private suspend fun persist(newState: AppCacheState) = withContext(Dispatchers.IO) {
        _state.value = newState
        runCatching {
            val tmp = File(context.filesDir, "playlistrx_cache_v1.json.tmp")
            tmp.writeText(json.encodeToString(newState), Charsets.UTF_8)
            tmp.renameTo(cacheFile)
        }
    }

    suspend fun saveRunResult(
        userProfile: SpotifyUserProfile,
        snapshots: Map<String, PlaylistSnapshot>,
        record: RunRecord,
        logs: List<String>
    ) {
        val current = _state.value
        val updatedHistory = (listOf(record) + current.runHistory).take(50)
        persist(
            current.copy(
                userProfile = userProfile,
                snapshots = snapshots,
                runHistory = updatedHistory,
                lastLogLines = logs.takeLast(400),
                lastSyncEpochMs = record.completedAtEpochMs
            )
        )
    }

    suspend fun saveFailedRun(record: RunRecord, logs: List<String>) {
        val current = _state.value
        val updatedHistory = (listOf(record) + current.runHistory).take(50)
        persist(
            current.copy(
                runHistory = updatedHistory,
                lastLogLines = logs.takeLast(400)
            )
        )
    }

    suspend fun saveSync(
        userProfile: SpotifyUserProfile,
        snapshots: Map<String, PlaylistSnapshot>,
        logs: List<String>
    ) {
        val current = _state.value
        // Preserve rejected tracks from the last generation run during read-only syncs
        val merged = snapshots.mapValues { (key, snap) ->
            val prevRejected = current.snapshots[key]?.visibleRejectedTracks.orEmpty()
            if (snap.rejectedTracks.isEmpty() && prevRejected.isNotEmpty()) {
                snap.copy(rejectedTracks = prevRejected)
            } else snap
        }
        persist(
            current.copy(
                userProfile = userProfile,
                snapshots = merged,
                lastLogLines = (current.lastLogLines + logs).takeLast(400),
                lastSyncEpochMs = System.currentTimeMillis()
            )
        )
    }

    suspend fun saveUserProfile(profile: SpotifyUserProfile) {
        persist(_state.value.copy(userProfile = profile))
    }

    suspend fun clear() {
        persist(AppCacheState())
        withContext(Dispatchers.IO) {
            if (cacheFile.exists()) cacheFile.delete()
        }
    }
}
