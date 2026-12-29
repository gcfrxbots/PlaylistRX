package com.playlistrx.app.domain

import com.playlistrx.app.data.spotify.ManagedPlaylistGuard
import com.playlistrx.app.data.spotify.SpotifyGateway
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.UUID
import kotlin.random.Random

data class ProcessingProgress(
    val isRunning: Boolean = false,
    val stage: String = "",
    val detail: String = "",
    val percent: Float = 0f,
    val logs: List<String> = emptyList()
)

data class ProcessingResult(
    val record: RunRecord,
    val snapshots: Map<String, PlaylistSnapshot>,
    val userProfile: SpotifyUserProfile,
    val logs: List<String>
)

/**
 * Full port of PlaylistRX.py's playlist processing pipeline:
 * 1. Ensures the 3 [RX] playlists exist & registers them in [ManagedPlaylistGuard].
 * 2. Fetches user top tracks & reads [RX] Songs I Hear Too Much (read-only for tracks!).
 * 3. Generates [RX] Radio first (mirroring PlaylistRX.py order).
 * 4. Generates [RX] Master (dedup -> weight filter -> truncate masterSongsLimit -> integrate Radio -> shuffle).
 * 5. Uploads cute handmade cover art to the 3 [RX] playlists if enabled.
 * 6. Builds full track-by-track snapshots with weight breakdowns for the UI.
 */
class PlaylistProcessor(
    private val gateway: SpotifyGateway,
    private val coverProvider: suspend (ManagedPlaylistRole) -> ByteArray? = { null },
    private val random: Random = Random.Default
) {
    private val _progress = MutableStateFlow(ProcessingProgress())
    val progress: StateFlow<ProcessingProgress> = _progress.asStateFlow()

    private val dateFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")

    suspend fun runFullPrescription(
        settings: AppSettings,
        trigger: String = "Manual",
        onProgressUpdate: (ProcessingProgress) -> Unit = {}
    ): ProcessingResult {
        val startedAt = System.currentTimeMillis()
        val logs = mutableListOf<String>()
        val warnings = mutableListOf<String>()
        gateway.resetApiCallCount()

        fun log(message: String) {
            logs += message
            if (logs.size > 300) logs.removeAt(0)
        }

        fun update(stage: String, detail: String, percent: Float, logLine: String? = null) {
            if (logLine != null) log(logLine)
            val snap = ProcessingProgress(
                isRunning = true,
                stage = stage,
                detail = detail,
                percent = percent.coerceIn(0f, 1f),
                logs = logs.toList()
            )
            _progress.value = snap
            onProgressUpdate(snap)
        }

        val today = LocalDate.now().format(dateFormatter)
        val masterName = settings.global.playlistNameFor(ManagedPlaylistRole.MASTER)
        val radioName = settings.global.playlistNameFor(ManagedPlaylistRole.RADIO)
        val tooMuchName = settings.global.playlistNameFor(ManagedPlaylistRole.TOO_MUCH)

        return try {
            update("Connecting", "Checking Spotify profile…", 0.04f, "Starting PlaylistRX run ($trigger)")
            val user = gateway.getCurrentUser()
            val guard = ManagedPlaylistGuard(user.id)

            update("Preparing Playlists", "Locating [RX] playlists…", 0.08f, "Authenticated as ${user.displayName} (${user.id})")
            val masterId = gateway.getOrCreateManagedPlaylist(
                role = ManagedPlaylistRole.MASTER,
                name = masterName,
                description = ManagedPlaylistRole.MASTER.playlistDescription,
                guard = guard
            )
            val tooMuchId = gateway.getOrCreateManagedPlaylist(
                role = ManagedPlaylistRole.TOO_MUCH,
                name = tooMuchName,
                description = ManagedPlaylistRole.TOO_MUCH.playlistDescription,
                guard = guard
            )
            val radioId = gateway.getOrCreateManagedPlaylist(
                role = ManagedPlaylistRole.RADIO,
                name = radioName,
                description = ManagedPlaylistRole.RADIO.playlistDescription,
                guard = guard
            )

            val masterEffective = settings.resolveFor(ManagedPlaylistRole.MASTER)
            val radioEffective = settings.resolveFor(ManagedPlaylistRole.RADIO)
            val tooMuchEffective = settings.resolveFor(ManagedPlaylistRole.TOO_MUCH)

            // Fetch top tracks (supports per-playlist count & time range overrides)
            val topTracksByRange = mutableMapOf<String, List<String>>()
            val requestedRanges = listOf(masterEffective, radioEffective, tooMuchEffective)
                .groupBy { it.topTracksTimeRange.apiValue }
            requestedRanges.forEach { (rangeApi, effs) ->
                val maxForRange = effs.maxOf { it.topTracksCount }.coerceIn(0, 500)
                if (maxForRange > 0) {
                    update(
                        "Reading History",
                        "Fetching your top $maxForRange tracks…",
                        0.14f,
                        "Fetching top $maxForRange tracks ($rangeApi)"
                    )
                    topTracksByRange[rangeApi] = gateway.getUserTopTracks(maxForRange, rangeApi)
                    log("Fetched ${topTracksByRange[rangeApi]?.size ?: 0} top tracks ($rangeApi)")
                } else {
                    topTracksByRange[rangeApi] = emptyList()
                }
            }
            fun topPositionsFor(eff: EffectivePlaylistSettings): Map<String, Int> =
                topTracksByRange[eff.topTracksTimeRange.apiValue]
                    .orEmpty()
                    .take(eff.topTracksCount.coerceIn(0, 500))
                    .withIndex()
                    .associate { (idx, tid) -> tid to idx }

            val masterTopPositions = topPositionsFor(masterEffective)
            val radioTopPositions = topPositionsFor(radioEffective)
            val tooMuchTopPositions = topPositionsFor(tooMuchEffective)

            // Read "Songs I Hear Too Much" (STRICTLY READ-ONLY for tracks)
            update("Analyzing Fatigue", "Reading $tooMuchName…", 0.22f, "Reading $tooMuchName")
            val tooMuchRawIds = gateway.getPlaylistTracks(tooMuchId)
            val tooMuchCounts = linkedMapOf<String, Int>()
            for (tid in tooMuchRawIds) {
                tooMuchCounts[tid] = (tooMuchCounts[tid] ?: 0) + 1
            }
            val uniqueTooMuchIds = tooMuchCounts.keys.toList()
            val tooMuchInfo = if (uniqueTooMuchIds.isNotEmpty()) {
                gateway.getTracksInfo(uniqueTooMuchIds)
            } else emptyMap()

            val ignoredOverplayed = settings.global.ignoredOverplayedArtists
                .map { it.trim().lowercase() }
                .filter { it.isNotEmpty() }
                .toSet()
            val artistTooMuchCounts = WeightCalculator.computeArtistTooMuchCounts(tooMuchRawIds, tooMuchInfo)
                .filterKeys { it.trim().lowercase() !in ignoredOverplayed }

            val masterAutoBlacklist = WeightCalculator.computeAutoBlacklistedArtists(
                artistTooMuchCounts, masterEffective.weighting.artistBlacklistMinSongs
            )
            val radioAutoBlacklist = WeightCalculator.computeAutoBlacklistedArtists(
                artistTooMuchCounts, radioEffective.weighting.artistBlacklistMinSongs
            )
            val tooMuchAutoBlacklist = WeightCalculator.computeAutoBlacklistedArtists(
                artistTooMuchCounts, tooMuchEffective.weighting.artistBlacklistMinSongs
            )

            log("Too Much has ${tooMuchRawIds.size} entries (${uniqueTooMuchIds.size} unique tracks, ${artistTooMuchCounts.size} artists)")
            if (masterAutoBlacklist.isNotEmpty() && masterEffective.artistBlacklistEnabled) {
                log("Auto-blacklisted artists (${masterEffective.weighting.artistBlacklistMinSongs}+ songs): ${masterAutoBlacklist.joinToString(", ")}")
            }

            // 0. Index user's personal playlists (excluding Discover Weekly, Spotify auto-playlists, & [RX] playlists)
            val playlistTracksCache = linkedMapOf<String, List<String>>()
            update("Indexing Playlists", "Checking your personal playlists…", 0.25f, "Indexing personal Spotify playlists")
            val allUserPlaylists = runCatching { gateway.getAllUserPlaylists() }.getOrDefault(emptyList())
            val personalPlaylists = allUserPlaylists.filter { isPersonalUserPlaylist(it, user.id) }
            val userPlaylistTrackIds = linkedSetOf<String>()
            personalPlaylists.forEach { pl ->
                val tracks = playlistTracksCache.getOrPut(pl.id) {
                    runCatching { gateway.getPlaylistTracks(pl.id) }.getOrDefault(emptyList())
                }
                userPlaylistTrackIds.addAll(tracks)
            }
            log("Indexed ${personalPlaylists.size} personal playlists (${userPlaylistTrackIds.size} unique tracks)")

            // 1. Fetch source playlists (used as fallback if Master is empty for Radio seeding, and for Master generation)
            val sourcePlaylistNames = masterEffective.playlistsToInclude.ifEmpty { listOf("Liked Songs") }
            val cachedSourceTracks = linkedMapOf<String, List<String>>()
            suspend fun loadSourceTracks(): List<String> {
                if (cachedSourceTracks.isEmpty()) {
                    sourcePlaylistNames.forEachIndexed { idx, name ->
                        update(
                            "Reading Sources",
                            "Loading $name (${idx + 1}/${sourcePlaylistNames.size})…",
                            0.28f + 0.08f * (idx.toFloat() / sourcePlaylistNames.size.coerceAtLeast(1)),
                            "Reading source playlist: $name"
                        )
                        val tracks = if (name.equals("Liked Songs", ignoreCase = true)) {
                            gateway.getLikedTracks()
                        } else {
                            val pid = gateway.findPlaylistIdByName(name)
                            if (pid != null) {
                                playlistTracksCache.getOrPut(pid) { gateway.getPlaylistTracks(pid) }
                            } else {
                                warnings += "Playlist '$name' was not found"
                                log("Warning: playlist '$name' not found")
                                emptyList()
                            }
                        }
                        cachedSourceTracks[name] = tracks
                        log("  $name: ${tracks.size} tracks")
                    }
                }
                return cachedSourceTracks.values.flatten()
            }

            // 2. Generate [RX] Radio FIRST (mirrors PlaylistRX.py)
            update("Generating Radio", "Building artist pool for $radioName…", 0.36f, "Generating $radioName…")
            val radioTrackIds = mutableListOf<String>()
            val radioTrackMetadataCache = linkedMapOf<String, TrackMetadata>()
            radioTrackMetadataCache.putAll(tooMuchInfo)

            if (settings.radio.includeDiscoverWeeklyInRadio) {
                val discoverId = gateway.findPlaylistIdByName("Discover Weekly")
                if (discoverId != null) {
                    val dwTracks = gateway.getPlaylistTracks(discoverId)
                    radioTrackIds.addAll(dwTracks)
                    log("Included ${dwTracks.size} tracks from Discover Weekly")
                } else {
                    warnings += "Discover Weekly playlist not found"
                    log("Note: Discover Weekly not found (skipping)")
                }
            }

            var seedTrackIds = gateway.getPlaylistTracks(masterId)
            if (seedTrackIds.isEmpty()) {
                log("Master playlist is empty — seeding Radio from source playlists")
                seedTrackIds = loadSourceTracks()
            }
            val seedUniqueIds = seedTrackIds.distinct()
            val seedInfo = if (seedUniqueIds.isNotEmpty()) {
                gateway.getTracksInfo(seedUniqueIds)
            } else emptyMap()
            radioTrackMetadataCache.putAll(seedInfo)

            val artistIdToName = linkedMapOf<String, String>()
            for (meta in seedInfo.values) {
                if (!meta.artistId.isNullOrBlank()) {
                    artistIdToName.putIfAbsent(meta.artistId, meta.artistName)
                }
            }

            val numArtists = settings.radio.numberOfRadioArtists.coerceAtLeast(0)
            val chosenArtistIds = if (artistIdToName.size <= numArtists) {
                artistIdToName.keys.toList()
            } else {
                artistIdToName.keys.toList().shuffled(random).take(numArtists)
            }
            log("Selected ${chosenArtistIds.size} seed artists for Radio")

            var radioFilteredOut = 0
            val radioRejected = mutableListOf<RejectedTrackEntry>()
            val masterRejected = mutableListOf<RejectedTrackEntry>()
            chosenArtistIds.forEachIndexed { idx, artistId ->
                val artistName = artistIdToName[artistId] ?: "Unknown"
                val progressFrac = 0.40f + 0.25f * ((idx + 1).toFloat() / chosenArtistIds.size.coerceAtLeast(1))
                update(
                    "Generating Radio",
                    "Artist ${idx + 1}/${chosenArtistIds.size}: $artistName",
                    progressFrac
                )

                val matchedAutoBl = if (radioEffective.artistBlacklistEnabled) {
                    radioAutoBlacklist.firstOrNull { artistName.contains(it, ignoreCase = true) }
                } else null
                val matchedManualBl = if (radioEffective.artistBlacklistEnabled && matchedAutoBl == null) {
                    radioEffective.manualArtistBlacklist.firstOrNull {
                        it.isNotBlank() && artistName.contains(it.trim(), ignoreCase = true)
                    }
                } else null
                if (matchedAutoBl != null || matchedManualBl != null) {
                    val reason = if (matchedAutoBl != null) {
                        "Auto-blacklisted artist '$matchedAutoBl' (${radioEffective.weighting.artistBlacklistMinSongs}+ songs in Too Much)"
                    } else {
                        "Manual artist blacklist match ('$matchedManualBl')"
                    }
                    log("  Radio skipped blacklisted artist: $artistName")
                    // Record seed tracks by this artist as rejected for searchability
                    seedInfo.values.filter { it.artistId == artistId }.forEach { seedMeta ->
                        val eval = WeightCalculator.evaluate(
                            seedMeta, radioTopPositions, tooMuchCounts, artistTooMuchCounts, radioAutoBlacklist, radioEffective,
                            userPlaylistTrackIds = userPlaylistTrackIds
                        )
                        radioRejected += RejectedTrackEntry(
                            track = seedMeta,
                            reason = reason,
                            category = RejectionCategory.BLACKLISTED_ARTIST,
                            evaluation = eval
                        )
                    }
                    return@forEachIndexed
                }

                val topSongs = try {
                    gateway.getArtistTopTracks(artistId, artistName, settings.radio.artistTopTracksMarket)
                } catch (e: Exception) {
                    warnings += "Could not load tracks for $artistName: ${e.message}"
                    log("  Warning: failed to load tracks for $artistName (${e.message})")
                    emptyList()
                }

                val eligible = mutableListOf<String>()
                for (t in topSongs) {
                    radioTrackMetadataCache.putIfAbsent(t.id, t)
                    val eval = WeightCalculator.evaluate(
                        track = t,
                        topPositions = radioTopPositions,
                        tooMuchCounts = tooMuchCounts,
                        artistTooMuchCountsByName = artistTooMuchCounts,
                        autoBlacklistedArtistNames = radioAutoBlacklist,
                        settings = radioEffective,
                        userPlaylistTrackIds = userPlaylistTrackIds
                    )
                    val matchedWord = if (radioEffective.applyExcludedWords) {
                        WeightCalculator.findMatchingExcludedWord(t.name, radioEffective.excludedWords)
                    } else null
                    if (matchedWord != null) {
                        radioRejected += RejectedTrackEntry(
                            track = t,
                            reason = "Title contains excluded word \"$matchedWord\"",
                            category = RejectionCategory.EXCLUDED_WORD,
                            evaluation = eval
                        )
                        continue
                    }
                    if (settings.radio.removeRadioSongsByWeight) {
                        if (random.nextDouble() >= eval.inclusionProbability.toDouble()) {
                            radioFilteredOut++
                            val pct = (eval.inclusionProbability * 100f).toInt()
                            radioRejected += RejectedTrackEntry(
                                track = t,
                                reason = "Did not pass weight roll (weight ${WeightCalculator.trimNum(eval.finalWeight)}, $pct% chance)",
                                category = RejectionCategory.WEIGHT_ROLLED_OUT,
                                evaluation = eval
                            )
                            continue
                        }
                    }
                    eligible += t.id
                }

                if (eligible.isNotEmpty()) {
                    val pickCount = settings.radio.radioArtistSongs.coerceAtLeast(1).coerceAtMost(eligible.size)
                    val picked = if (pickCount >= eligible.size) eligible else eligible.shuffled(random).take(pickCount)
                    radioTrackIds.addAll(picked)
                }
            }

            if (radioFilteredOut > 0) {
                log("Filtered out $radioFilteredOut radio tracks by weight")
            }
            val finalRadioTracks = radioTrackIds.toMutableList().also { it.shuffle(random) }
            update("Updating Radio", "Writing ${finalRadioTracks.size} tracks to $radioName…", 0.67f)
            gateway.clearManagedPlaylist(radioId, guard)
            if (finalRadioTracks.isNotEmpty()) {
                gateway.addTracksToManagedPlaylist(radioId, finalRadioTracks, guard)
            }
            log("Updated $radioName with ${finalRadioTracks.size} tracks")

            // 3. Generate [RX] Master
            update("Generating Master", "Collecting tracks from source playlists…", 0.72f, "Generating $masterName…")
            val rawMasterIds = loadSourceTracks()
            val uniqueSourceIds = rawMasterIds.distinct()
            val missingIds = uniqueSourceIds.filterNot { radioTrackMetadataCache.containsKey(it) }
            if (missingIds.isNotEmpty()) {
                update("Fetching Metadata", "Loading info for ${missingIds.size} tracks…", 0.76f)
                val fetched = gateway.getTracksInfo(missingIds) { done, total ->
                    val frac = 0.76f + 0.08f * (done.toFloat() / total.coerceAtLeast(1))
                    update("Fetching Metadata", "Track info $done/$total", frac)
                }
                radioTrackMetadataCache.putAll(fetched)
            }

            val dedupMap = linkedMapOf<String, TrackMetadata>()
            for (tid in uniqueSourceIds) {
                val meta = radioTrackMetadataCache[tid] ?: continue
                val key = if (masterEffective.deduplicateByTitleAndArtist) {
                    "${meta.name} - ${meta.artistName}"
                } else {
                    meta.id
                }
                dedupMap[key] = meta
            }

            val selectedMasterIds = mutableListOf<String>()
            val masterEvalById = mutableMapOf<String, WeightEvaluation>()
            var masterBlacklistedCount = 0
            var masterExcludedTitleCount = 0
            var masterWeightedOutCount = 0

            for (meta in dedupMap.values) {
                val eval = WeightCalculator.evaluate(
                    track = meta,
                    topPositions = masterTopPositions,
                    tooMuchCounts = tooMuchCounts,
                    artistTooMuchCountsByName = artistTooMuchCounts,
                    autoBlacklistedArtistNames = masterAutoBlacklist,
                    settings = masterEffective,
                    userPlaylistTrackIds = userPlaylistTrackIds
                )
                masterEvalById[meta.id] = eval
                val matchedWord = if (masterEffective.applyExcludedWords) {
                    WeightCalculator.findMatchingExcludedWord(meta.name, masterEffective.excludedWords)
                } else null
                if (matchedWord != null) {
                    masterExcludedTitleCount++
                    masterRejected += RejectedTrackEntry(
                        track = meta,
                        reason = "Title contains excluded word \"$matchedWord\"",
                        category = RejectionCategory.EXCLUDED_WORD,
                        evaluation = eval
                    )
                    continue
                }
                if (eval.isBlacklisted) {
                    masterBlacklistedCount++
                    masterRejected += RejectedTrackEntry(
                        track = meta,
                        reason = eval.blacklistReason ?: "Blacklisted artist",
                        category = RejectionCategory.BLACKLISTED_ARTIST,
                        evaluation = eval
                    )
                    continue
                }
                val included = random.nextDouble() < eval.inclusionProbability.toDouble()
                if (included) {
                    selectedMasterIds += meta.id
                } else {
                    masterWeightedOutCount++
                    val pct = (eval.inclusionProbability * 100f).toInt()
                    masterRejected += RejectedTrackEntry(
                        track = meta,
                        reason = "Did not pass weight roll (weight ${WeightCalculator.trimNum(eval.finalWeight)}, $pct% chance)",
                        category = RejectionCategory.WEIGHT_ROLLED_OUT,
                        evaluation = eval
                    )
                }
            }

            log(
                "Master selection: ${selectedMasterIds.size} kept, $masterWeightedOutCount dropped by weight, " +
                    "$masterBlacklistedCount blacklisted, $masterExcludedTitleCount title-filtered"
            )

            val masterLimit = settings.master.masterSongsLimit.coerceAtLeast(1)
            val preRadioMaster = selectedMasterIds.toMutableList()
            if (settings.master.shuffleMaster) {
                preRadioMaster.shuffle(random)
            }
            val truncatedMaster = if (preRadioMaster.size > masterLimit) {
                log("Truncating Master from ${preRadioMaster.size} to $masterLimit before Radio mix")
                preRadioMaster.drop(masterLimit).forEach { droppedId ->
                    val meta = radioTrackMetadataCache[droppedId] ?: return@forEach
                    val eval = masterEvalById[droppedId] ?: WeightCalculator.evaluate(
                        meta, masterTopPositions, tooMuchCounts, artistTooMuchCounts, masterAutoBlacklist, masterEffective,
                        userPlaylistTrackIds = userPlaylistTrackIds
                    )
                    masterRejected += RejectedTrackEntry(
                        track = meta,
                        reason = "Trimmed by Master songs cap ($masterLimit max before Radio mix)",
                        category = RejectionCategory.MASTER_CAP_TRUNCATED,
                        evaluation = eval
                    )
                }
                preRadioMaster.take(masterLimit).toMutableList()
            } else {
                preRadioMaster
            }

            val finalMasterTracks = truncatedMaster.toMutableList()
            if (settings.master.includeRadioInMaster && finalRadioTracks.isNotEmpty()) {
                log("Mixing ${finalRadioTracks.size} Radio tracks into $masterName")
                finalMasterTracks.addAll(finalRadioTracks)
                if (settings.master.shuffleMaster) {
                    finalMasterTracks.shuffle(random)
                }
            }

            update("Updating Master", "Writing ${finalMasterTracks.size} tracks to $masterName…", 0.88f)
            gateway.clearManagedPlaylist(masterId, guard)
            if (finalMasterTracks.isNotEmpty()) {
                gateway.addTracksToManagedPlaylist(masterId, finalMasterTracks, guard)
            }
            log("Updated $masterName with ${finalMasterTracks.size} tracks")

            // 4. Upload cute playlist cover art if enabled
            if (settings.global.assignPlaylistCovers) {
                update("Applying Covers", "Updating handmade playlist artwork…", 0.93f)
                val coverTargets = listOf(
                    ManagedPlaylistRole.MASTER to masterId,
                    ManagedPlaylistRole.RADIO to radioId,
                    ManagedPlaylistRole.TOO_MUCH to tooMuchId
                )
                for ((role, pid) in coverTargets) {
                    val bytes = runCatching { coverProvider(role) }.getOrNull() ?: continue
                    try {
                        gateway.uploadManagedPlaylistCover(pid, bytes, guard)
                        log("Applied cover icon to ${settings.global.playlistNameFor(role)}")
                    } catch (e: Exception) {
                        warnings += "Cover upload failed for ${role.shortTitle}: ${e.message}"
                        log("Warning: cover upload failed for ${role.shortTitle}: ${e.message}")
                    }
                }
            }

            // 5. Build track metadata for any radio tracks not yet in cache (e.g., Discover Weekly)
            val missingRadioInfo = finalRadioTracks.distinct().filterNot { radioTrackMetadataCache.containsKey(it) }
            if (missingRadioInfo.isNotEmpty()) {
                val extra = gateway.getTracksInfo(missingRadioInfo)
                radioTrackMetadataCache.putAll(extra)
            }

            val nowMs = System.currentTimeMillis()
            val masterSnapshot = buildSnapshot(
                role = ManagedPlaylistRole.MASTER,
                playlistId = masterId,
                name = masterName,
                description = ManagedPlaylistRole.MASTER.playlistDescription,
                trackIds = finalMasterTracks,
                trackInfo = radioTrackMetadataCache,
                topPositions = masterTopPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCounts = artistTooMuchCounts,
                autoBlacklisted = masterAutoBlacklist,
                effective = masterEffective,
                updatedAt = nowMs,
                rejectedTracks = masterRejected,
                userPlaylistTrackIds = userPlaylistTrackIds
            )
            val radioSnapshot = buildSnapshot(
                role = ManagedPlaylistRole.RADIO,
                playlistId = radioId,
                name = radioName,
                description = ManagedPlaylistRole.RADIO.playlistDescription,
                trackIds = finalRadioTracks,
                trackInfo = radioTrackMetadataCache,
                topPositions = radioTopPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCounts = artistTooMuchCounts,
                autoBlacklisted = radioAutoBlacklist,
                effective = radioEffective,
                updatedAt = nowMs,
                rejectedTracks = radioRejected,
                userPlaylistTrackIds = userPlaylistTrackIds
            )
            val tooMuchSnapshot = buildSnapshot(
                role = ManagedPlaylistRole.TOO_MUCH,
                playlistId = tooMuchId,
                name = tooMuchName,
                description = ManagedPlaylistRole.TOO_MUCH.playlistDescription,
                trackIds = tooMuchRawIds,
                trackInfo = radioTrackMetadataCache,
                topPositions = tooMuchTopPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCounts = artistTooMuchCounts,
                autoBlacklisted = tooMuchAutoBlacklist,
                effective = tooMuchEffective,
                updatedAt = nowMs,
                includeArtistFatigue = true,
                userPlaylistTrackIds = userPlaylistTrackIds
            )

            val record = RunRecord(
                id = UUID.randomUUID().toString(),
                startedAtEpochMs = startedAt,
                completedAtEpochMs = nowMs,
                trigger = trigger,
                success = true,
                masterCount = finalMasterTracks.size,
                radioCount = finalRadioTracks.size,
                tooMuchCount = tooMuchRawIds.size,
                blacklistedArtistCount = masterAutoBlacklist.size,
                apiCalls = gateway.apiCallCount,
                warnings = warnings
            )

            log("Run complete in ${(nowMs - startedAt) / 1000}s · ${gateway.apiCallCount} API calls")
            _progress.value = ProcessingProgress(
                isRunning = false,
                stage = "Complete",
                detail = "${finalMasterTracks.size} Master · ${finalRadioTracks.size} Radio",
                percent = 1f,
                logs = logs.toList()
            )

            ProcessingResult(
                record = record,
                snapshots = mapOf(
                    ManagedPlaylistRole.MASTER.name to masterSnapshot,
                    ManagedPlaylistRole.RADIO.name to radioSnapshot,
                    ManagedPlaylistRole.TOO_MUCH.name to tooMuchSnapshot
                ),
                userProfile = user,
                logs = logs.toList()
            )
        } catch (e: Exception) {
            log("Error: ${e.message ?: e::class.simpleName}")
            _progress.value = ProcessingProgress(
                isRunning = false,
                stage = "Failed",
                detail = e.message ?: "Unexpected error",
                percent = 0f,
                logs = logs.toList()
            )
            throw e
        }
    }

    /**
     * Read-only sync of the current 3 [RX] playlists and weights without modifying Spotify.
     */
    suspend fun syncCurrentPlaylists(settings: AppSettings): Triple<SpotifyUserProfile, Map<String, PlaylistSnapshot>, List<String>> {
        val logs = mutableListOf<String>()
        val user = gateway.getCurrentUser()
        val nowMs = System.currentTimeMillis()
        logs += "Syncing current playlists for ${user.displayName}…"

        val topCount = settings.global.topTracksCount.coerceIn(0, 500)
        val topIds = if (topCount > 0) {
            gateway.getUserTopTracks(topCount, settings.global.topTracksTimeRange.apiValue)
        } else emptyList()
        val topPositions = topIds.withIndex().associate { (idx, tid) -> tid to idx }

        val masterName = settings.global.playlistNameFor(ManagedPlaylistRole.MASTER)
        val radioName = settings.global.playlistNameFor(ManagedPlaylistRole.RADIO)
        val tooMuchName = settings.global.playlistNameFor(ManagedPlaylistRole.TOO_MUCH)

        val masterId = gateway.findPlaylistIdByName(masterName)
        val radioId = gateway.findPlaylistIdByName(radioName)
        val tooMuchId = gateway.findPlaylistIdByName(tooMuchName)

        val masterTracks = if (masterId != null) gateway.getPlaylistTracks(masterId) else emptyList()
        val radioTracks = if (radioId != null) gateway.getPlaylistTracks(radioId) else emptyList()
        val tooMuchTracks = if (tooMuchId != null) gateway.getPlaylistTracks(tooMuchId) else emptyList()

        val allUserPlaylists = runCatching { gateway.getAllUserPlaylists() }.getOrDefault(emptyList())
        val personalPlaylists = allUserPlaylists.filter { isPersonalUserPlaylist(it, user.id) }
        val userPlaylistTrackIds = linkedSetOf<String>()
        personalPlaylists.forEach { pl ->
            val tracks = when (pl.id) {
                masterId -> masterTracks
                radioId -> radioTracks
                tooMuchId -> tooMuchTracks
                else -> runCatching { gateway.getPlaylistTracks(pl.id) }.getOrDefault(emptyList())
            }
            userPlaylistTrackIds.addAll(tracks)
        }

        val allUnique = (masterTracks + radioTracks + tooMuchTracks).distinct()
        val trackInfo = if (allUnique.isNotEmpty()) gateway.getTracksInfo(allUnique) else emptyMap()

        val tooMuchCounts = linkedMapOf<String, Int>()
        for (tid in tooMuchTracks) tooMuchCounts[tid] = (tooMuchCounts[tid] ?: 0) + 1
        val ignoredOverplayed = settings.global.ignoredOverplayedArtists
            .map { it.trim().lowercase() }
            .filter { it.isNotEmpty() }
            .toSet()
        val artistTooMuchCounts = WeightCalculator.computeArtistTooMuchCounts(tooMuchTracks, trackInfo)
            .filterKeys { it.trim().lowercase() !in ignoredOverplayed }

        val masterEff = settings.resolveFor(ManagedPlaylistRole.MASTER)
        val radioEff = settings.resolveFor(ManagedPlaylistRole.RADIO)
        val tooMuchEff = settings.resolveFor(ManagedPlaylistRole.TOO_MUCH)

        val snapshots = mapOf(
            ManagedPlaylistRole.MASTER.name to buildSnapshot(
                role = ManagedPlaylistRole.MASTER,
                playlistId = masterId,
                name = masterName,
                description = if (masterId != null) "Synced from Spotify" else "Not created yet — tap Run Now",
                trackIds = masterTracks,
                trackInfo = trackInfo,
                topPositions = topPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCounts = artistTooMuchCounts,
                autoBlacklisted = WeightCalculator.computeAutoBlacklistedArtists(
                    artistTooMuchCounts, masterEff.weighting.artistBlacklistMinSongs
                ),
                effective = masterEff,
                updatedAt = nowMs,
                userPlaylistTrackIds = userPlaylistTrackIds
            ),
            ManagedPlaylistRole.RADIO.name to buildSnapshot(
                role = ManagedPlaylistRole.RADIO,
                playlistId = radioId,
                name = radioName,
                description = if (radioId != null) "Synced from Spotify" else "Not created yet — tap Run Now",
                trackIds = radioTracks,
                trackInfo = trackInfo,
                topPositions = topPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCounts = artistTooMuchCounts,
                autoBlacklisted = WeightCalculator.computeAutoBlacklistedArtists(
                    artistTooMuchCounts, radioEff.weighting.artistBlacklistMinSongs
                ),
                effective = radioEff,
                updatedAt = nowMs,
                userPlaylistTrackIds = userPlaylistTrackIds
            ),
            ManagedPlaylistRole.TOO_MUCH.name to buildSnapshot(
                role = ManagedPlaylistRole.TOO_MUCH,
                playlistId = tooMuchId,
                name = tooMuchName,
                description = if (tooMuchId != null) "Read-only — add songs here in Spotify" else "Not created yet — tap Run Now",
                trackIds = tooMuchTracks,
                trackInfo = trackInfo,
                topPositions = topPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCounts = artistTooMuchCounts,
                autoBlacklisted = WeightCalculator.computeAutoBlacklistedArtists(
                    artistTooMuchCounts, tooMuchEff.weighting.artistBlacklistMinSongs
                ),
                effective = tooMuchEff,
                updatedAt = nowMs,
                includeArtistFatigue = true,
                userPlaylistTrackIds = userPlaylistTrackIds
            )
        )
        logs += "Synced ${masterTracks.size} Master · ${radioTracks.size} Radio · ${tooMuchTracks.size} Too Much"
        return Triple(user, snapshots, logs)
    }

    private fun buildSnapshot(
        role: ManagedPlaylistRole,
        playlistId: String?,
        name: String,
        description: String,
        trackIds: List<String>,
        trackInfo: Map<String, TrackMetadata>,
        topPositions: Map<String, Int>,
        tooMuchCounts: Map<String, Int>,
        artistTooMuchCounts: Map<String, Int>,
        autoBlacklisted: Set<String>,
        effective: EffectivePlaylistSettings,
        updatedAt: Long,
        includeArtistFatigue: Boolean = false,
        rejectedTracks: List<RejectedTrackEntry> = emptyList(),
        userPlaylistTrackIds: Set<String>? = null
    ): PlaylistSnapshot {
        val occurrenceTotals = linkedMapOf<String, Int>()
        for (tid in trackIds) occurrenceTotals[tid] = (occurrenceTotals[tid] ?: 0) + 1

        val entries = trackIds.mapNotNull { tid ->
            val meta = trackInfo[tid] ?: return@mapNotNull null
            val eval = WeightCalculator.evaluate(
                track = meta,
                topPositions = topPositions,
                tooMuchCounts = tooMuchCounts,
                artistTooMuchCountsByName = artistTooMuchCounts,
                autoBlacklistedArtistNames = autoBlacklisted,
                settings = effective,
                userPlaylistTrackIds = userPlaylistTrackIds
            )
            PlaylistTrackEntry(
                track = meta,
                occurrences = occurrenceTotals[tid] ?: 1,
                evaluation = eval
            )
        }

        val avgWeight = if (entries.isNotEmpty()) {
            WeightCalculator.roundTenth(entries.map { it.evaluation.finalWeight }.average().toFloat())
        } else 0f
        val blacklisted = entries.count { it.evaluation.isBlacklisted }

        val fatigue = if (includeArtistFatigue) {
            WeightCalculator.computeArtistFatigueList(
                artistCountsByName = artistTooMuchCounts,
                trackInfo = trackInfo,
                cfg = effective.weighting,
                weightModifier = effective.weightModifier,
                blacklistEnabled = effective.artistBlacklistEnabled
            )
        } else emptyList()

        return PlaylistSnapshot(
            role = role,
            playlistId = playlistId,
            name = name,
            lastUpdatedEpochMs = updatedAt,
            tracks = entries,
            rejectedTracks = rejectedTracks,
            artistFatigue = fatigue,
            averageWeight = avgWeight,
            blacklistedCount = blacklisted,
            description = description
        )
    }

    companion object {
        private val SPOTIFY_AUTO_PLAYLIST_NAMES = setOf(
            "discover weekly",
            "release radar",
            "on repeat",
            "repeat rewind",
            "daylist",
            "time capsule",
            "dj"
        )

        /**
         * Returns true only for playlists owned by the user themselves (excluding Spotify
         * algorithmic/auto playlists like Discover Weekly, Daily Mix, Release Radar, etc.,
         * and excluding PlaylistRX's own managed [RX] playlists).
         */
        fun isPersonalUserPlaylist(playlist: PlaylistSummaryOption, currentUserId: String): Boolean {
            if (playlist.isSpecial) return false
            val trimmedName = playlist.name.trim()
            if (trimmedName.startsWith("[RX]")) return false
            if (playlist.ownerId.equals("spotify", ignoreCase = true)) return false
            if (playlist.ownerId.isNotBlank() &&
                currentUserId.isNotBlank() &&
                !playlist.ownerId.equals(currentUserId, ignoreCase = true)
            ) {
                return false
            }
            val lower = trimmedName.lowercase()
            if (lower in SPOTIFY_AUTO_PLAYLIST_NAMES) return false
            if (lower.startsWith("daily mix") || lower.startsWith("your top songs")) return false
            return true
        }
    }
}
