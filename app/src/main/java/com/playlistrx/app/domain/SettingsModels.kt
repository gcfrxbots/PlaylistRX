package com.playlistrx.app.domain

import kotlinx.serialization.Serializable

@Serializable
enum class TopTracksTimeRange(val apiValue: String, val label: String) {
    SHORT_TERM("short_term", "Short Term (~4 weeks)"),
    MEDIUM_TERM("medium_term", "Medium Term (~6 months)"),
    LONG_TERM("long_term", "Long Term (All time)")
}

@Serializable
enum class ScheduleFrequency(val label: String) {
    EVERY_12_HOURS("Every 12 hours"),
    DAILY("Daily"),
    EVERY_2_DAYS("Every 2 days"),
    WEEKLY("Weekly"),
    CUSTOM_HOURS("Custom interval")
}

@Serializable
enum class ManagedPlaylistRole(
    val displayTitle: String,
    val shortTitle: String,
    val coverAssetPath: String,
    val playlistDescription: String
) {
    MASTER(
        "[RX] Master",
        "Master",
        "covers/master.jpg",
        "A collection of all of the songs from the selected playlists, shuffled, with some songs you're sick of removed"
    ),
    RADIO(
        "[RX] Radio",
        "Radio",
        "covers/radio.jpg",
        "A collection of new and familiar music from new and familiar artists"
    ),
    TOO_MUCH(
        "[RX] Songs I Hear Too Much",
        "Songs I Hear Too Much",
        "covers/too_much.jpg",
        "Your playlist of songs you're sick of. PlaylistRX will make you less likely to hear these songs."
    )
}

@Serializable
data class WeightingConfig(
    val baseWeight: Float = 10f,
    val notInUserPlaylistsBaseWeight: Float = 9f,
    val minWeight: Float = 0f,
    val maxWeight: Float = 10f,
    val tooMuchOncePenalty: Float = 5f,
    val tooMuchTwicePenalty: Float = 7f,
    val tooMuchThreePlusPenalty: Float = 9f,
    val topTier1MaxRank: Int = 50,
    val topTier1Penalty: Float = 5f,
    val topTier2MaxRank: Int = 100,
    val topTier2Penalty: Float = 4f,
    val topTier3MaxRank: Int = 200,
    val topTier3Penalty: Float = 3f,
    val artistTooMuchTier1MinSongs: Int = 3,
    val artistTooMuchTier1Penalty: Float = 2f,
    val artistTooMuchTier2MinSongs: Int = 6,
    val artistTooMuchTier2Penalty: Float = 3f,
    val artistBlacklistMinSongs: Int = 10
)

@Serializable
data class TrackFilterConfig(
    val genreFilterEnabled: Boolean = false,
    val allowedGenres: List<String> = emptyList(),
    val genreOutsidePenalty: Float = 10f,
    val yearFilterEnabled: Boolean = false,
    val minReleaseYear: Int? = null,
    val maxReleaseYear: Int? = null,
    val yearOutsidePenalty: Float = 10f,
    val intensityFilterEnabled: Boolean = false,
    val minIntensity: Int = 0,
    val maxIntensity: Int = 100,
    val minBpm: Int? = null,
    val maxBpm: Int? = null,
    val intensityOutsidePenalty: Float = 10f
) {
    val hasActiveGenreFilter: Boolean
        get() = genreFilterEnabled && allowedGenres.any { it.isNotBlank() }

    val hasActiveYearFilter: Boolean
        get() = yearFilterEnabled && (minReleaseYear != null || maxReleaseYear != null)

    val hasAnyActiveFilter: Boolean
        get() = hasActiveGenreFilter || hasActiveYearFilter || intensityFilterEnabled
}

@Serializable
data class GlobalSettings(
    val playlistsToInclude: List<String> = listOf("Liked Songs"),
    val weightModifier: Float = 1.0f,
    val artistIHearTooMuchEnabled: Boolean = true,
    val artistBlacklistEnabled: Boolean = true,
    val manualArtistBlacklist: List<String> = emptyList(),
    val ignoredOverplayedArtists: List<String> = emptyList(),
    val excludedWords: List<String> = listOf("Commentary", "Documentary", "Live"),
    val topTracksCount: Int = 200,
    val topTracksTimeRange: TopTracksTimeRange = TopTracksTimeRange.MEDIUM_TERM,
    val assignPlaylistCovers: Boolean = true,
    val deduplicateByTitleAndArtist: Boolean = true,
    val masterPlaylistName: String = "[RX] Master",
    val radioPlaylistName: String = "[RX] Radio",
    val tooMuchPlaylistName: String = "[RX] Songs I Hear Too Much",
    val weighting: WeightingConfig = WeightingConfig(),
    val filters: TrackFilterConfig = TrackFilterConfig()
) {
    fun playlistNameFor(role: ManagedPlaylistRole): String = when (role) {
        ManagedPlaylistRole.MASTER -> ensureRxPrefix(masterPlaylistName, ManagedPlaylistRole.MASTER.displayTitle)
        ManagedPlaylistRole.RADIO -> ensureRxPrefix(radioPlaylistName, ManagedPlaylistRole.RADIO.displayTitle)
        ManagedPlaylistRole.TOO_MUCH -> ensureRxPrefix(tooMuchPlaylistName, ManagedPlaylistRole.TOO_MUCH.displayTitle)
    }

    companion object {
        fun ensureRxPrefix(name: String, fallback: String): String {
            val trimmed = name.trim()
            if (trimmed.isEmpty()) return fallback
            return if (trimmed.startsWith("[RX] ")) trimmed
            else if (trimmed.startsWith("[RX]")) "[RX] " + trimmed.removePrefix("[RX]").trim()
            else "[RX] $trimmed"
        }
    }
}

@Serializable
data class PlaylistOverrideConfig(
    val weightModifierOverride: Float? = null,
    val artistIHearTooMuchOverride: Boolean? = null,
    val artistBlacklistOverride: Boolean? = null,
    val manualArtistBlacklistOverride: List<String>? = null,
    val excludedWordsOverride: List<String>? = null,
    val deduplicateByTitleAndArtistOverride: Boolean? = null,
    val topTracksCountOverride: Int? = null,
    val topTracksTimeRangeOverride: TopTracksTimeRange? = null,
    val notInUserPlaylistsBaseWeightOverride: Float? = null,
    val weightingOverride: WeightingConfig? = null,
    val filtersOverride: TrackFilterConfig? = null
) {
    val activeOverrideCount: Int
        get() = listOfNotNull(
            weightModifierOverride,
            artistIHearTooMuchOverride,
            artistBlacklistOverride,
            manualArtistBlacklistOverride,
            excludedWordsOverride,
            deduplicateByTitleAndArtistOverride,
            topTracksCountOverride,
            topTracksTimeRangeOverride,
            notInUserPlaylistsBaseWeightOverride,
            weightingOverride,
            filtersOverride
        ).size
}

@Serializable
data class MasterPlaylistSettings(
    val masterSongsLimit: Int = 700,
    val includeRadioInMaster: Boolean = true,
    val radioSongsToMixIntoMaster: Int? = null,
    val shuffleMaster: Boolean = true,
    val applyExcludedWords: Boolean = false,
    val playlistsToIncludeOverride: List<String>? = null,
    val overrides: PlaylistOverrideConfig = PlaylistOverrideConfig()
)

@Serializable
data class RadioPlaylistSettings(
    val numberOfRadioArtists: Int = 80,
    val radioArtistSongs: Int = 8,
    val removeRadioSongsByWeight: Boolean = true,
    val applyArtistTooMuchPenalty: Boolean = false,
    val applyExcludedWords: Boolean = true,
    val artistTopTracksMarket: String = "US",
    val similarArtistHopsEnabled: Boolean = false,
    val similarArtistHopsPercent: Int = 50,
    val overrides: PlaylistOverrideConfig = PlaylistOverrideConfig()
)

@Serializable
data class CustomPlaylistConfig(
    val id: String,
    val name: String,
    val description: String = "A custom shuffled playlist built by PlaylistRX",
    val coverId: String = "custom_01",
    val songsLimit: Int = 500,
    val shuffleTracks: Boolean = true,
    val applyExcludedWords: Boolean = false,
    val playlistsToIncludeOverride: List<String>? = null,
    val newMusicEnabled: Boolean = false,
    val newMusicArtistCount: Int = 25,
    val newMusicSongsPerArtist: Int = 5,
    val newMusicApplyWeight: Boolean = true,
    val newMusicApplyArtistTooMuchPenalty: Boolean = false,
    val newMusicApplyExcludedWords: Boolean = true,
    val newMusicMarket: String = "US",
    val similarArtistHopsEnabled: Boolean = false,
    val similarArtistHopsPercent: Int = 50,
    val overrides: PlaylistOverrideConfig = PlaylistOverrideConfig()
) {
    fun displayName(): String = GlobalSettings.ensureRxPrefix(name, "[RX] Custom Mix")
}

@Serializable
data class TooMuchPlaylistSettings(
    val overrides: PlaylistOverrideConfig = PlaylistOverrideConfig()
)

@Serializable
data class ScheduleSettings(
    val enabled: Boolean = true,
    val frequency: ScheduleFrequency = ScheduleFrequency.DAILY,
    val customIntervalHours: Int = 24,
    val hourOfDay: Int = 3,
    val minuteOfHour: Int = 0,
    val requireUnmeteredNetwork: Boolean = false,
    val requireBatteryNotLow: Boolean = true,
    val requireCharging: Boolean = false
)

@Serializable
data class UpdateSettings(
    val autoCheckDaily: Boolean = true,
    val repoOwner: String = "gcfrxbots",
    val repoName: String = "PlaylistRX",
    val branch: String = "main",
    val lastCheckedEpochMs: Long = 0L,
    val skippedVersionCode: Int? = null
)

@Serializable
data class AppSettings(
    val spotifyClientId: String = DEFAULT_CLIENT_ID,
    val spotifyRedirectUri: String = DEFAULT_REDIRECT_URI,
    val initialSetupCompleted: Boolean = false,
    val global: GlobalSettings = GlobalSettings(),
    val master: MasterPlaylistSettings = MasterPlaylistSettings(),
    val radio: RadioPlaylistSettings = RadioPlaylistSettings(),
    val tooMuch: TooMuchPlaylistSettings = TooMuchPlaylistSettings(),
    val customPlaylists: List<CustomPlaylistConfig> = emptyList(),
    val schedule: ScheduleSettings = ScheduleSettings(),
    val updates: UpdateSettings = UpdateSettings()
) {
    fun resolveFor(role: ManagedPlaylistRole): EffectivePlaylistSettings {
        val overrides = when (role) {
            ManagedPlaylistRole.MASTER -> master.overrides
            ManagedPlaylistRole.RADIO -> radio.overrides
            ManagedPlaylistRole.TOO_MUCH -> tooMuch.overrides
        }
        val playlistsToInclude = when (role) {
            ManagedPlaylistRole.MASTER -> master.playlistsToIncludeOverride ?: global.playlistsToInclude
            else -> global.playlistsToInclude
        }
        val applyArtistTooMuch = when (role) {
            ManagedPlaylistRole.MASTER -> overrides.artistIHearTooMuchOverride ?: global.artistIHearTooMuchEnabled
            ManagedPlaylistRole.RADIO -> overrides.artistIHearTooMuchOverride ?: radio.applyArtistTooMuchPenalty
            ManagedPlaylistRole.TOO_MUCH -> overrides.artistIHearTooMuchOverride ?: global.artistIHearTooMuchEnabled
        }
        val applyExcluded = when (role) {
            ManagedPlaylistRole.MASTER -> master.applyExcludedWords
            ManagedPlaylistRole.RADIO -> radio.applyExcludedWords
            ManagedPlaylistRole.TOO_MUCH -> false
        }
        val baseWeighting = overrides.weightingOverride ?: global.weighting
        val resolvedWeighting = overrides.notInUserPlaylistsBaseWeightOverride?.let {
            baseWeighting.copy(notInUserPlaylistsBaseWeight = it)
        } ?: baseWeighting
        return EffectivePlaylistSettings(
            role = role,
            playlistsToInclude = playlistsToInclude,
            weightModifier = overrides.weightModifierOverride ?: global.weightModifier,
            artistIHearTooMuchEnabled = applyArtistTooMuch,
            artistBlacklistEnabled = overrides.artistBlacklistOverride ?: global.artistBlacklistEnabled,
            manualArtistBlacklist = overrides.manualArtistBlacklistOverride ?: global.manualArtistBlacklist,
            ignoredOverplayedArtists = global.ignoredOverplayedArtists,
            excludedWords = overrides.excludedWordsOverride ?: global.excludedWords,
            applyExcludedWords = applyExcluded,
            deduplicateByTitleAndArtist = overrides.deduplicateByTitleAndArtistOverride ?: global.deduplicateByTitleAndArtist,
            topTracksCount = overrides.topTracksCountOverride ?: global.topTracksCount,
            topTracksTimeRange = overrides.topTracksTimeRangeOverride ?: global.topTracksTimeRange,
            weighting = resolvedWeighting,
            filters = overrides.filtersOverride ?: global.filters
        )
    }

    fun resolveForCustom(custom: CustomPlaylistConfig): EffectivePlaylistSettings {
        val overrides = custom.overrides
        val baseWeighting = overrides.weightingOverride ?: global.weighting
        val resolvedWeighting = overrides.notInUserPlaylistsBaseWeightOverride?.let {
            baseWeighting.copy(notInUserPlaylistsBaseWeight = it)
        } ?: baseWeighting
        return EffectivePlaylistSettings(
            role = ManagedPlaylistRole.MASTER,
            playlistsToInclude = custom.playlistsToIncludeOverride ?: global.playlistsToInclude,
            weightModifier = overrides.weightModifierOverride ?: global.weightModifier,
            artistIHearTooMuchEnabled = overrides.artistIHearTooMuchOverride ?: global.artistIHearTooMuchEnabled,
            artistBlacklistEnabled = overrides.artistBlacklistOverride ?: global.artistBlacklistEnabled,
            manualArtistBlacklist = overrides.manualArtistBlacklistOverride ?: global.manualArtistBlacklist,
            ignoredOverplayedArtists = global.ignoredOverplayedArtists,
            excludedWords = overrides.excludedWordsOverride ?: global.excludedWords,
            applyExcludedWords = custom.applyExcludedWords,
            deduplicateByTitleAndArtist = overrides.deduplicateByTitleAndArtistOverride ?: global.deduplicateByTitleAndArtist,
            topTracksCount = overrides.topTracksCountOverride ?: global.topTracksCount,
            topTracksTimeRange = overrides.topTracksTimeRangeOverride ?: global.topTracksTimeRange,
            weighting = resolvedWeighting,
            filters = overrides.filtersOverride ?: global.filters
        )
    }

    companion object {
        const val DEFAULT_CLIENT_ID = ""
        const val DEFAULT_REDIRECT_URI = "playlistrx://callback"
    }
}

data class EffectivePlaylistSettings(
    val role: ManagedPlaylistRole,
    val playlistsToInclude: List<String>,
    val weightModifier: Float,
    val artistIHearTooMuchEnabled: Boolean,
    val artistBlacklistEnabled: Boolean,
    val manualArtistBlacklist: List<String>,
    val ignoredOverplayedArtists: List<String> = emptyList(),
    val excludedWords: List<String>,
    val applyExcludedWords: Boolean,
    val deduplicateByTitleAndArtist: Boolean = true,
    val topTracksCount: Int = 200,
    val topTracksTimeRange: TopTracksTimeRange = TopTracksTimeRange.MEDIUM_TERM,
    val weighting: WeightingConfig,
    val filters: TrackFilterConfig = TrackFilterConfig()
)
