package com.playlistrx.app.data.spotify

import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.SpotifyUserProfile
import com.playlistrx.app.domain.TrackMetadata

data class AudioFeatureResult(
    val intensityScore: Int? = null,
    val bpm: Int? = null,
    val source: String? = null
)

/**
 * Abstraction over Spotify Web API operations used by [com.playlistrx.app.domain.PlaylistProcessor]
 * so the processor is cleanly unit-testable with a fake implementation.
 */
interface SpotifyGateway {
    val apiCallCount: Int
    fun resetApiCallCount()

    fun setDiagnosticLogger(logger: ((String) -> Unit)?) {}

    suspend fun getCurrentUser(): SpotifyUserProfile
    suspend fun getAllUserPlaylists(): List<PlaylistSummaryOption>
    suspend fun findPlaylistIdByName(name: String): String?
    suspend fun getOrCreateManagedPlaylist(
        role: ManagedPlaylistRole,
        name: String,
        description: String,
        guard: ManagedPlaylistGuard
    ): String

    suspend fun getOrCreateCustomManagedPlaylist(
        customId: String,
        name: String,
        description: String,
        guard: ManagedPlaylistGuard
    ): String = error("Custom managed playlists not implemented by this gateway")

    suspend fun getArtistsGenres(artistIds: List<String>): Map<String, List<String>> = emptyMap()

    /**
     * Multi-source artist genre lookup keyed by lowercase trimmed artistName (and artistId when available),
     * combining Spotify, Wikipedia batch categories/descriptions, and Apple Music/iTunes artist genres.
     */
    suspend fun getRichArtistGenres(artists: List<Pair<String?, String>>): Map<String, List<String>> {
        val byId = getArtistsGenres(artists.mapNotNull { it.first?.takeIf(String::isNotBlank) })
        val out = linkedMapOf<String, List<String>>()
        for ((aid, name) in artists) {
            val g = aid?.let { byId[it] }.orEmpty()
            if (g.isNotEmpty() && name.isNotBlank()) {
                out[name.trim().lowercase()] = g
            }
        }
        return out
    }

    /** Returns map of Spotify track ID -> Pair(intensityScore 0..100, bpm). */
    suspend fun getAudioFeatures(trackIds: List<String>): Map<String, Pair<Int, Int>> = emptyMap()

    /**
     * Multi-source BPM & Intensity lookup (ReccoBeats ID + ISRC -> Deezer BPM fallback).
     * Defaults to calling [getAudioFeatures] for backwards compatibility with test fakes.
     */
    suspend fun getAudioFeaturesForTracks(tracks: List<TrackMetadata>): Map<String, AudioFeatureResult> {
        return getAudioFeatures(tracks.map { it.id }).mapValues { (_, pair) ->
            AudioFeatureResult(intensityScore = pair.first, bpm = pair.second, source = "Audio")
        }
    }

    /** Returns list of similar artists as Pair(spotifyArtistIdOrNull, artistName). */
    suspend fun getSimilarArtists(artistId: String, artistName: String): List<Pair<String?, String>> = emptyList()

    suspend fun getPlaylistTracks(playlistId: String): List<String>
    suspend fun getPlaylistTracks(playlistId: String, onBatch: (fetched: Int) -> Unit): List<String> =
        getPlaylistTracks(playlistId)

    suspend fun getLikedTracks(onBatch: (fetched: Int) -> Unit = {}): List<String>
    suspend fun getUserTopTracks(maxTracks: Int, timeRange: String): List<String>
    suspend fun getTracksInfo(trackIds: List<String>, onProgress: (done: Int, total: Int) -> Unit = { _, _ -> }): Map<String, TrackMetadata>
    suspend fun getArtistTopTracks(artistId: String, artistName: String, market: String): List<TrackMetadata>

    suspend fun clearManagedPlaylist(playlistId: String, guard: ManagedPlaylistGuard)
    suspend fun addTracksToManagedPlaylist(playlistId: String, trackIds: List<String>, guard: ManagedPlaylistGuard)

    /**
     * Replaces a managed playlist's tracks with the fewest possible API calls:
     * atomic PUT for the first up to 100 tracks (or empty clear), followed by POST batches of 100.
     */
    suspend fun replaceManagedPlaylistTracks(
        playlistId: String,
        trackIds: List<String>,
        guard: ManagedPlaylistGuard,
        onBatch: (written: Int, total: Int) -> Unit = { _, _ -> }
    ) {
        clearManagedPlaylist(playlistId, guard)
        if (trackIds.isNotEmpty()) {
            addTracksToManagedPlaylist(playlistId, trackIds, guard)
        }
        onBatch(trackIds.size, trackIds.size)
    }

    suspend fun updateManagedPlaylistDescription(
        playlistId: String,
        description: String,
        guard: ManagedPlaylistGuard
    ) {}

    suspend fun uploadManagedPlaylistCover(playlistId: String, jpegBytes: ByteArray, guard: ManagedPlaylistGuard)
}
