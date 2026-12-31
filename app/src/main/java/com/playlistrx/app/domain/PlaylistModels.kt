package com.playlistrx.app.domain

import kotlinx.serialization.Serializable

@Serializable
data class TrackMetadata(
    val id: String,
    val name: String,
    val artistName: String,
    val artistId: String? = null,
    val albumName: String? = null,
    val albumArtUrl: String? = null,
    val durationMs: Long = 0L,
    val releaseYear: Int? = null,
    val artistGenres: List<String> = emptyList(),
    val intensityScore: Int? = null,
    val bpm: Int? = null,
    val isrc: String? = null,
    val intensitySource: String? = null
)

@Serializable
data class WeightAdjustment(
    val label: String,
    val delta: Float,
    val detail: String
)

@Serializable
data class WeightEvaluation(
    val baseWeight: Float,
    val finalWeight: Float,
    val inclusionProbability: Float,
    val isBlacklisted: Boolean,
    val blacklistReason: String? = null,
    val tooMuchOccurrences: Int = 0,
    val topTrackRank: Int? = null,
    val artistTooMuchCount: Int = 0,
    val notInUserPlaylist: Boolean = false,
    val breakdown: List<WeightAdjustment> = emptyList()
)

@Serializable
data class PlaylistTrackEntry(
    val track: TrackMetadata,
    val occurrences: Int = 1,
    val sourceLabel: String? = null,
    val evaluation: WeightEvaluation
)

@Serializable
data class ArtistFatigueEntry(
    val artistName: String,
    val artistId: String? = null,
    val tooMuchSongCount: Int,
    val isBlacklisted: Boolean,
    val appliedPenalty: Float
)

@Serializable
enum class RejectionCategory(val label: String) {
    BLACKLISTED_ARTIST("Blacklisted Artist"),
    EXCLUDED_WORD("Excluded Word"),
    WEIGHT_ROLLED_OUT("Weight Roll"),
    MASTER_CAP_TRUNCATED("Over Master Cap"),
    DEDUPLICATED("Duplicate")
}

@Serializable
data class RejectedTrackEntry(
    val track: TrackMetadata,
    val reason: String,
    val category: RejectionCategory,
    val evaluation: WeightEvaluation
)

@Serializable
data class PlaylistSnapshot(
    val role: ManagedPlaylistRole,
    val playlistId: String? = null,
    val name: String,
    val lastUpdatedEpochMs: Long = 0L,
    val tracks: List<PlaylistTrackEntry> = emptyList(),
    val rejectedTracks: List<RejectedTrackEntry> = emptyList(),
    val artistFatigue: List<ArtistFatigueEntry> = emptyList(),
    val averageWeight: Float = 0f,
    val blacklistedCount: Int = 0,
    val description: String = "",
    val customPlaylistId: String? = null
) {
    val visibleRejectedTracks: List<RejectedTrackEntry>
        get() = rejectedTracks.filter { it.category != RejectionCategory.DEDUPLICATED }
}

@Serializable
data class RunRecord(
    val id: String,
    val startedAtEpochMs: Long,
    val completedAtEpochMs: Long,
    val trigger: String, // "Manual" or "Scheduled"
    val success: Boolean,
    val masterCount: Int = 0,
    val radioCount: Int = 0,
    val tooMuchCount: Int = 0,
    val blacklistedArtistCount: Int = 0,
    val customPlaylistCounts: Map<String, Int> = emptyMap(),
    val apiCalls: Int = 0,
    val errorMessage: String? = null,
    val warnings: List<String> = emptyList()
)

@Serializable
data class PlaylistSummaryOption(
    val id: String,
    val name: String,
    val trackCount: Int,
    val isSpecial: Boolean = false,
    val ownerId: String = ""
)

@Serializable
data class SpotifyUserProfile(
    val id: String,
    val displayName: String,
    val email: String? = null,
    val avatarUrl: String? = null
)

@Serializable
data class AppCacheState(
    val userProfile: SpotifyUserProfile? = null,
    val snapshots: Map<String, PlaylistSnapshot> = emptyMap(),
    val runHistory: List<RunRecord> = emptyList(),
    val lastLogLines: List<String> = emptyList(),
    val lastSyncEpochMs: Long = 0L
) {
    fun snapshotFor(role: ManagedPlaylistRole): PlaylistSnapshot? = snapshots[role.name]

    fun snapshotForCustom(customId: String): PlaylistSnapshot? = snapshots["CUSTOM_$customId"]
}
