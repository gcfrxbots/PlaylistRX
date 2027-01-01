package com.playlistrx.app.domain

import java.util.UUID

data class CustomPlaylistPreset(
    val id: String,
    val label: String,
    val defaultName: String,
    val defaultDescription: String,
    val coverId: String,
    val summary: String,
    val songsLimit: Int,
    val shuffleTracks: Boolean = true,
    val applyExcludedWords: Boolean = true,
    val newMusicEnabled: Boolean = true,
    val newMusicArtistCount: Int = 20,
    val newMusicSongsPerArtist: Int = 3,
    val newMusicApplyWeight: Boolean = true,
    val newMusicApplyArtistTooMuchPenalty: Boolean = false,
    val newMusicApplyExcludedWords: Boolean = true,
    val similarArtistHopsEnabled: Boolean = true,
    val similarArtistHopsPercent: Int = 35,
    val overrides: PlaylistOverrideConfig = PlaylistOverrideConfig()
) {
    fun buildConfig(
        nameOverride: String? = null,
        descriptionOverride: String? = null,
        coverIdOverride: String? = null,
        newMusicEnabledOverride: Boolean? = null
    ): CustomPlaylistConfig {
        val resolvedName = GlobalSettings.ensureRxPrefix(
            nameOverride?.takeIf { it.isNotBlank() } ?: defaultName,
            defaultName
        )
        return CustomPlaylistConfig(
            id = UUID.randomUUID().toString().take(8),
            name = resolvedName,
            description = descriptionOverride?.trim()?.ifBlank { defaultDescription } ?: defaultDescription,
            coverId = coverIdOverride?.takeIf { it.isNotBlank() } ?: coverId,
            songsLimit = songsLimit,
            shuffleTracks = shuffleTracks,
            applyExcludedWords = applyExcludedWords,
            newMusicEnabled = newMusicEnabledOverride ?: newMusicEnabled,
            newMusicArtistCount = newMusicArtistCount,
            newMusicSongsPerArtist = newMusicSongsPerArtist,
            newMusicApplyWeight = newMusicApplyWeight,
            newMusicApplyArtistTooMuchPenalty = newMusicApplyArtistTooMuchPenalty,
            newMusicApplyExcludedWords = newMusicApplyExcludedWords,
            similarArtistHopsEnabled = similarArtistHopsEnabled,
            similarArtistHopsPercent = similarArtistHopsPercent,
            overrides = overrides
        )
    }
}

object CustomPlaylistPresets {
    val ALL: List<CustomPlaylistPreset> = listOf(
        CustomPlaylistPreset(
            id = "chill",
            label = "Chill",
            defaultName = "[RX] Chill",
            defaultDescription = "Laid-back, low-intensity tracks for unwinding and relaxing.",
            coverId = "preset_chill",
            summary = "Intensity 0–35 · 200 cap · New Music (15×3, 35% hops)",
            songsLimit = 200,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 15,
            newMusicSongsPerArtist = 3,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 35,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    intensityFilterEnabled = true,
                    minIntensity = 0,
                    maxIntensity = 35,
                    intensityOutsidePenalty = 10f
                )
            )
        ),
        CustomPlaylistPreset(
            id = "workout",
            label = "Workout",
            defaultName = "[RX] Workout",
            defaultDescription = "High-energy tracks built to keep your pace up.",
            coverId = "preset_workout",
            summary = "Intensity 70–100 · 150 cap · New Music (20×3, 30% hops)",
            songsLimit = 150,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 20,
            newMusicSongsPerArtist = 3,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 30,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    intensityFilterEnabled = true,
                    minIntensity = 70,
                    maxIntensity = 100,
                    intensityOutsidePenalty = 10f
                )
            )
        ),
        CustomPlaylistPreset(
            id = "old_school",
            label = "Old School",
            defaultName = "[RX] Old School",
            defaultDescription = "1975–2000 rock, hard rock, metal, and alternative classics.",
            coverId = "preset_old_school",
            summary = "1975–2000 · Rock/Metal/Alt · 250 cap · New Music (20×4, 40% hops)",
            songsLimit = 250,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 20,
            newMusicSongsPerArtist = 4,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 40,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    yearFilterEnabled = true,
                    minReleaseYear = 1975,
                    maxReleaseYear = 2000,
                    yearOutsidePenalty = 10f,
                    genreFilterEnabled = true,
                    allowedGenres = listOf("Rock", "Classic Rock", "Hard Rock", "Metal", "Alternative", "Grunge"),
                    genreOutsidePenalty = 7f
                )
            )
        ),
        CustomPlaylistPreset(
            id = "focus",
            label = "Focus & Study",
            defaultName = "[RX] Focus & Study",
            defaultDescription = "Calm, steady grooves for deep work, reading, and studying.",
            coverId = "preset_focus",
            summary = "Intensity 0–42 · Lo-Fi/Ambient/Acoustic/Jazz · 150 cap · 50% hops",
            songsLimit = 150,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 15,
            newMusicSongsPerArtist = 4,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 50,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    intensityFilterEnabled = true,
                    minIntensity = 0,
                    maxIntensity = 42,
                    intensityOutsidePenalty = 10f,
                    genreFilterEnabled = true,
                    allowedGenres = listOf("Lo-Fi", "Ambient", "Instrumental", "Classical", "Jazz", "Acoustic", "Folk", "Indie"),
                    genreOutsidePenalty = 6f
                )
            )
        ),
        CustomPlaylistPreset(
            id = "road_trip",
            label = "Road Trip",
            defaultName = "[RX] Road Trip",
            defaultDescription = "Upbeat sing-along favorites and open-road anthems.",
            coverId = "preset_road_trip",
            summary = "Intensity 45–85 · 300 cap · New Music (25×4, 30% hops)",
            songsLimit = 300,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 25,
            newMusicSongsPerArtist = 4,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 30,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    intensityFilterEnabled = true,
                    minIntensity = 45,
                    maxIntensity = 85,
                    intensityOutsidePenalty = 8f
                )
            )
        ),
        CustomPlaylistPreset(
            id = "late_night",
            label = "Late Night",
            defaultName = "[RX] Late Night",
            defaultDescription = "Moody, smooth after-hours tracks for winding down.",
            coverId = "preset_late_night",
            summary = "Intensity 15–52 · R&B/Indie/Dream Pop/Electronic · 175 cap · 45% hops",
            songsLimit = 175,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 15,
            newMusicSongsPerArtist = 3,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 45,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    intensityFilterEnabled = true,
                    minIntensity = 15,
                    maxIntensity = 52,
                    intensityOutsidePenalty = 9f,
                    genreFilterEnabled = true,
                    allowedGenres = listOf("R&B", "Indie", "Dream Pop", "Alternative", "Electronic", "Lo-Fi", "Soul", "Jazz"),
                    genreOutsidePenalty = 5f
                )
            )
        ),
        CustomPlaylistPreset(
            id = "discovery",
            label = "Discovery Radar",
            defaultName = "[RX] Discovery Radar",
            defaultDescription = "Heavy on fresh tracks and similar-artist hops outside your playlists.",
            coverId = "preset_discovery",
            summary = "100 cap · New Music (40×4, 75% hops) · Discovery weight 10",
            songsLimit = 100,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 40,
            newMusicSongsPerArtist = 4,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 75,
            overrides = PlaylistOverrideConfig(
                notInUserPlaylistsBaseWeightOverride = 10f,
                weightModifierOverride = 1.2f
            )
        ),
        CustomPlaylistPreset(
            id = "modern",
            label = "2010s+ Fresh",
            defaultName = "[RX] 2010s+ Fresh",
            defaultDescription = "Modern rotation featuring music released from 2010 to present.",
            coverId = "preset_modern",
            summary = "Year 2010+ · 250 cap · New Music (20×3, 35% hops)",
            songsLimit = 250,
            applyExcludedWords = true,
            newMusicEnabled = true,
            newMusicArtistCount = 20,
            newMusicSongsPerArtist = 3,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 35,
            overrides = PlaylistOverrideConfig(
                filtersOverride = TrackFilterConfig(
                    yearFilterEnabled = true,
                    minReleaseYear = 2010,
                    maxReleaseYear = null,
                    yearOutsidePenalty = 10f
                )
            )
        )
    )

    fun forId(id: String): CustomPlaylistPreset? = ALL.firstOrNull { it.id == id }
}
