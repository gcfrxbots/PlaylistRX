package com.playlistrx.app.data.spotify

import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.SpotifyUserProfile
import com.playlistrx.app.domain.TrackMetadata

/**
 * Abstraction over Spotify Web API operations used by [com.playlistrx.app.domain.PlaylistProcessor]
 * so the processor is cleanly unit-testable with a fake implementation.
 */
interface SpotifyGateway {
    val apiCallCount: Int
    fun resetApiCallCount()

    suspend fun getCurrentUser(): SpotifyUserProfile
    suspend fun getAllUserPlaylists(): List<PlaylistSummaryOption>
    suspend fun findPlaylistIdByName(name: String): String?
    suspend fun getOrCreateManagedPlaylist(
        role: ManagedPlaylistRole,
        name: String,
        description: String,
        guard: ManagedPlaylistGuard
    ): String

    suspend fun getPlaylistTracks(playlistId: String): List<String>
    suspend fun getLikedTracks(onBatch: (fetched: Int) -> Unit = {}): List<String>
    suspend fun getUserTopTracks(maxTracks: Int, timeRange: String): List<String>
    suspend fun getTracksInfo(trackIds: List<String>, onProgress: (done: Int, total: Int) -> Unit = { _, _ -> }): Map<String, TrackMetadata>
    suspend fun getArtistTopTracks(artistId: String, artistName: String, market: String): List<TrackMetadata>

    suspend fun clearManagedPlaylist(playlistId: String, guard: ManagedPlaylistGuard)
    suspend fun addTracksToManagedPlaylist(playlistId: String, trackIds: List<String>, guard: ManagedPlaylistGuard)
    suspend fun uploadManagedPlaylistCover(playlistId: String, jpegBytes: ByteArray, guard: ManagedPlaylistGuard)
}
