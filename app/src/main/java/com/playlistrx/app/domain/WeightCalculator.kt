package com.playlistrx.app.domain

import kotlin.math.roundToInt

/**
 * Pure, deterministic port of PlaylistRX.py's track & artist weight formula.
 * Every threshold, penalty, modifier, and clamp value comes from [EffectivePlaylistSettings].
 */
object WeightCalculator {

    const val MAX_WEIGHT = 10f
    const val TOP_TIER_1_MAX_RANK = 50
    const val TOP_TIER_2_MAX_RANK = 100
    const val TOP_TIER_3_MAX_RANK = 200
    const val ARTIST_TIER_1_MIN_SONGS = 3
    const val ARTIST_TIER_2_MIN_SONGS = 6

    fun evaluate(
        track: TrackMetadata,
        topPositions: Map<String, Int>,
        tooMuchCounts: Map<String, Int>,
        artistTooMuchCountsByName: Map<String, Int>,
        autoBlacklistedArtistNames: Set<String>,
        settings: EffectivePlaylistSettings,
        userPlaylistTrackIds: Set<String>? = null
    ): WeightEvaluation {
        val cfg = settings.weighting
        val modifier = settings.weightModifier.coerceAtLeast(0f)
        val breakdown = mutableListOf<WeightAdjustment>()

        val notInUserPlaylist = userPlaylistTrackIds != null && !userPlaylistTrackIds.contains(track.id)
        val rawStartingWeight = if (notInUserPlaylist) cfg.notInUserPlaylistsBaseWeight else cfg.baseWeight
        val startingWeight = rawStartingWeight.coerceIn(0f, MAX_WEIGHT)

        val tmCount = tooMuchCounts[track.id] ?: 0
        val topIdx = topPositions[track.id] // 0-based index like PlaylistRX.py
        val artistCount = findArtistTooMuchCount(track.artistName, artistTooMuchCountsByName)

        val isIgnoredOverplayed = settings.ignoredOverplayedArtists.any {
            it.isNotBlank() && track.artistName.equals(it.trim(), ignoreCase = true)
        }

        // Check blacklist (case-insensitive substring match, mirroring PlaylistRX.py)
        if (settings.artistBlacklistEnabled) {
            val matchedAuto = if (!isIgnoredOverplayed) {
                autoBlacklistedArtistNames.firstOrNull { bl ->
                    bl.isNotBlank() && track.artistName.contains(bl, ignoreCase = true)
                }
            } else null
            if (matchedAuto != null) {
                return WeightEvaluation(
                    baseWeight = startingWeight,
                    finalWeight = 0f,
                    inclusionProbability = 0f,
                    isBlacklisted = true,
                    blacklistReason = "Auto-blacklisted ($matchedAuto has ${cfg.artistBlacklistMinSongs}+ songs in Songs I Hear Too Much)",
                    tooMuchOccurrences = tmCount,
                    topTrackRank = topIdx?.plus(1),
                    artistTooMuchCount = artistCount,
                    notInUserPlaylist = notInUserPlaylist,
                    breakdown = listOf(
                        WeightAdjustment(
                            label = "Blacklisted Artist",
                            delta = -startingWeight,
                            detail = "Matched '$matchedAuto' (${cfg.artistBlacklistMinSongs}+ songs in Songs I Hear Too Much)"
                        )
                    )
                )
            }

            val matchedManual = settings.manualArtistBlacklist.firstOrNull { bl ->
                bl.isNotBlank() && track.artistName.contains(bl.trim(), ignoreCase = true)
            }
            if (matchedManual != null) {
                return WeightEvaluation(
                    baseWeight = startingWeight,
                    finalWeight = 0f,
                    inclusionProbability = 0f,
                    isBlacklisted = true,
                    blacklistReason = "Manual blacklist match ('$matchedManual')",
                    tooMuchOccurrences = tmCount,
                    topTrackRank = topIdx?.plus(1),
                    artistTooMuchCount = artistCount,
                    notInUserPlaylist = notInUserPlaylist,
                    breakdown = listOf(
                        WeightAdjustment(
                            label = "Manual Blacklist",
                            delta = -startingWeight,
                            detail = "Matched '$matchedManual'"
                        )
                    )
                )
            }
        }

        var weight = startingWeight

        // 1. "Songs I Hear Too Much" occurrences penalty
        val tmBasePenalty = when {
            tmCount <= 0 -> 0f
            tmCount == 1 -> cfg.tooMuchOncePenalty
            tmCount == 2 -> cfg.tooMuchTwicePenalty
            else -> cfg.tooMuchThreePlusPenalty
        }
        if (tmBasePenalty > 0f && modifier > 0f) {
            val delta = -(tmBasePenalty * modifier)
            weight += delta
            val label = when {
                tmCount == 1 -> "In \"Songs I Hear Too Much\" (1×)"
                tmCount == 2 -> "In \"Songs I Hear Too Much\" (2×)"
                else -> "In \"Songs I Hear Too Much\" (${tmCount}×)"
            }
            breakdown += WeightAdjustment(
                label = label,
                delta = roundTenth(delta),
                detail = "-${trimNum(tmBasePenalty)} × ${trimNum(modifier)} modifier"
            )
        }

        // 2. Top tracks rank penalty (0-based idx matching Python: pos < 50 / < 100 / < 200)
        if (topIdx != null) {
            val topBasePenalty = when {
                topIdx < TOP_TIER_1_MAX_RANK -> cfg.topTier1Penalty
                topIdx < TOP_TIER_2_MAX_RANK -> cfg.topTier2Penalty
                topIdx < TOP_TIER_3_MAX_RANK -> cfg.topTier3Penalty
                else -> 0f
            }
            if (topBasePenalty > 0f && modifier > 0f) {
                val delta = -(topBasePenalty * modifier)
                weight += delta
                breakdown += WeightAdjustment(
                    label = "Top Track #${topIdx + 1}",
                    delta = roundTenth(delta),
                    detail = "-${trimNum(topBasePenalty)} × ${trimNum(modifier)} modifier"
                )
            }
        }

        // 3. Artist fatigue penalty (3+ songs / 6+ songs in Songs I Hear Too Much)
        if (!isIgnoredOverplayed && settings.artistIHearTooMuchEnabled && artistCount >= ARTIST_TIER_1_MIN_SONGS) {
            val artistBasePenalty = when {
                artistCount >= ARTIST_TIER_2_MIN_SONGS -> cfg.artistTooMuchTier2Penalty
                artistCount >= ARTIST_TIER_1_MIN_SONGS -> cfg.artistTooMuchTier1Penalty
                else -> 0f
            }
            if (artistBasePenalty > 0f && modifier > 0f) {
                val delta = -(artistBasePenalty * modifier)
                weight += delta
                breakdown += WeightAdjustment(
                    label = "Artist I Hear Too Much ($artistCount songs)",
                    delta = roundTenth(delta),
                    detail = "-${trimNum(artistBasePenalty)} × ${trimNum(modifier)} modifier"
                )
            }
        }

        // 4. Content filters (Genre, Release Year, Intensity / BPM) — all OFF by default
        val filters = settings.filters
        if (filters.hasActiveGenreFilter && track.artistGenres.isNotEmpty()) {
            val allowedClean = filters.allowedGenres.map { it.trim() }.filter { it.isNotEmpty() }
            val matchedGenre = track.artistGenres.any { g ->
                allowedClean.any { allowed -> g.contains(allowed, ignoreCase = true) }
            }
            if (!matchedGenre && filters.genreOutsidePenalty > 0f && modifier > 0f) {
                val delta = -(filters.genreOutsidePenalty * modifier)
                weight += delta
                breakdown += WeightAdjustment(
                    label = "Genre Filter",
                    delta = roundTenth(delta),
                    detail = "Genres (${track.artistGenres.take(3).joinToString()}) outside allowed list"
                )
            }
        }
        if (filters.hasActiveYearFilter && track.releaseYear != null) {
            val tooOld = filters.minReleaseYear != null && track.releaseYear < filters.minReleaseYear
            val tooNew = filters.maxReleaseYear != null && track.releaseYear > filters.maxReleaseYear
            if ((tooOld || tooNew) && filters.yearOutsidePenalty > 0f && modifier > 0f) {
                val delta = -(filters.yearOutsidePenalty * modifier)
                weight += delta
                breakdown += WeightAdjustment(
                    label = "Release Year (${track.releaseYear})",
                    delta = roundTenth(delta),
                    detail = "Outside ${filters.minReleaseYear ?: "any"}–${filters.maxReleaseYear ?: "any"}"
                )
            }
        }
        if (filters.intensityFilterEnabled) {
            val resolvedIntensity = track.intensityScore ?: GenreIntensityEstimator.computeGuaranteedIntensity(track)
            val intensityOutside = resolvedIntensity < filters.minIntensity || resolvedIntensity > filters.maxIntensity
            val bpmOutside = track.bpm != null && (
                (filters.minBpm != null && track.bpm < filters.minBpm) ||
                    (filters.maxBpm != null && track.bpm > filters.maxBpm)
                )
            if ((intensityOutside || bpmOutside) && filters.intensityOutsidePenalty > 0f && modifier > 0f) {
                val delta = -(filters.intensityOutsidePenalty * modifier)
                weight += delta
                breakdown += WeightAdjustment(
                    label = "Intensity ($resolvedIntensity/100)",
                    delta = roundTenth(delta),
                    detail = "Outside ${filters.minIntensity}–${filters.maxIntensity}/100"
                )
            }
        }

        val clamped = weight.coerceIn(cfg.minWeight, MAX_WEIGHT)
        val finalWeight = roundTenth(clamped)
        val denominator = if (cfg.baseWeight > 0f) cfg.baseWeight.coerceAtMost(MAX_WEIGHT) else MAX_WEIGHT
        val probability = (finalWeight / denominator).coerceIn(0f, 1f)

        return WeightEvaluation(
            baseWeight = startingWeight,
            finalWeight = finalWeight,
            inclusionProbability = probability,
            isBlacklisted = false,
            blacklistReason = null,
            tooMuchOccurrences = tmCount,
            topTrackRank = topIdx?.plus(1),
            artistTooMuchCount = artistCount,
            notInUserPlaylist = notInUserPlaylist,
            breakdown = breakdown
        )
    }

    fun isTitleExcluded(title: String, excludedWords: List<String>): Boolean =
        findMatchingExcludedWord(title, excludedWords) != null

    fun findMatchingExcludedWord(title: String, excludedWords: List<String>): String? {
        if (excludedWords.isEmpty() || title.isBlank()) return null
        return excludedWords.firstOrNull { word ->
            val trimmed = word.trim()
            trimmed.isNotEmpty() && title.contains(trimmed, ignoreCase = true)
        }?.trim()
    }

    fun computeArtistTooMuchCounts(
        tooMuchTrackIds: List<String>,
        trackInfo: Map<String, TrackMetadata>
    ): Map<String, Int> {
        val counts = linkedMapOf<String, Int>()
        for (tid in tooMuchTrackIds) {
            val artist = trackInfo[tid]?.artistName?.takeIf { it.isNotBlank() } ?: continue
            counts[artist] = (counts[artist] ?: 0) + 1
        }
        return counts
    }

    fun computeAutoBlacklistedArtists(
        artistCountsByName: Map<String, Int>,
        threshold: Int
    ): Set<String> {
        if (threshold <= 0) return emptySet()
        return artistCountsByName.filterValues { it >= threshold }.keys.toSet()
    }

    fun computeArtistFatigueList(
        artistCountsByName: Map<String, Int>,
        trackInfo: Map<String, TrackMetadata>,
        cfg: WeightingConfig,
        weightModifier: Float,
        blacklistEnabled: Boolean
    ): List<ArtistFatigueEntry> {
        val artistIdByName = trackInfo.values
            .filter { it.artistName.isNotBlank() && !it.artistId.isNullOrBlank() }
            .associate { it.artistName to it.artistId }
        return artistCountsByName.entries
            .sortedByDescending { it.value }
            .map { (name, count) ->
                val isBlacklisted = blacklistEnabled && count >= cfg.artistBlacklistMinSongs
                val penalty = when {
                    isBlacklisted -> cfg.baseWeight.coerceAtMost(MAX_WEIGHT)
                    count >= ARTIST_TIER_2_MIN_SONGS -> cfg.artistTooMuchTier2Penalty * weightModifier
                    count >= ARTIST_TIER_1_MIN_SONGS -> cfg.artistTooMuchTier1Penalty * weightModifier
                    else -> 0f
                }
                ArtistFatigueEntry(
                    artistName = name,
                    artistId = artistIdByName[name],
                    tooMuchSongCount = count,
                    isBlacklisted = isBlacklisted,
                    appliedPenalty = roundTenth(penalty)
                )
            }
    }

    fun simulate(
        tooMuchCount: Int,
        topRankOneBased: Int?,
        artistTooMuchCount: Int,
        config: WeightingConfig,
        weightModifier: Float,
        artistTooMuchEnabled: Boolean,
        artistBlacklistEnabled: Boolean,
        inUserPlaylists: Boolean = true
    ): WeightEvaluation {
        val sampleTrack = TrackMetadata(
            id = "sim_track",
            name = "Simulated Song",
            artistName = "Simulated Artist"
        )
        val topPositions = if (topRankOneBased != null && topRankOneBased > 0) {
            mapOf(sampleTrack.id to (topRankOneBased - 1))
        } else emptyMap()
        val tooMuchCounts = if (tooMuchCount > 0) {
            mapOf(sampleTrack.id to tooMuchCount)
        } else emptyMap()
        val artistCounts = if (artistTooMuchCount > 0) {
            mapOf(sampleTrack.artistName to artistTooMuchCount)
        } else emptyMap()
        val autoBlacklisted = if (artistBlacklistEnabled) {
            computeAutoBlacklistedArtists(artistCounts, config.artistBlacklistMinSongs)
        } else emptySet()

        val effective = EffectivePlaylistSettings(
            role = ManagedPlaylistRole.MASTER,
            playlistsToInclude = emptyList(),
            weightModifier = weightModifier,
            artistIHearTooMuchEnabled = artistTooMuchEnabled,
            artistBlacklistEnabled = artistBlacklistEnabled,
            manualArtistBlacklist = emptyList(),
            excludedWords = emptyList(),
            applyExcludedWords = false,
            weighting = config
        )
        return evaluate(
            track = sampleTrack,
            topPositions = topPositions,
            tooMuchCounts = tooMuchCounts,
            artistTooMuchCountsByName = artistCounts,
            autoBlacklistedArtistNames = autoBlacklisted,
            settings = effective,
            userPlaylistTrackIds = if (inUserPlaylists) setOf(sampleTrack.id) else emptySet()
        )
    }

    private fun findArtistTooMuchCount(
        artistName: String,
        artistCountsByName: Map<String, Int>
    ): Int {
        artistCountsByName[artistName]?.let { return it }
        return artistCountsByName.entries
            .firstOrNull { it.key.equals(artistName, ignoreCase = true) }
            ?.value ?: 0
    }

    fun roundTenth(value: Float): Float = (value * 10f).roundToInt() / 10f

    fun trimNum(value: Float): String {
        val r = roundTenth(value)
        return if (r == r.toInt().toFloat()) r.toInt().toString() else r.toString()
    }
}
