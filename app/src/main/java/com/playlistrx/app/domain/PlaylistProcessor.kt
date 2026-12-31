package com.playlistrx.app.domain

import com.playlistrx.app.data.spotify.ManagedPlaylistGuard
import com.playlistrx.app.data.spotify.SpotifyApiException
import com.playlistrx.app.data.spotify.SpotifyGateway
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.Locale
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
 * Optimized port of PlaylistRX.py's playlist processing pipeline:
 * 1. Ensures the 3 [RX] playlists exist & registers them in [ManagedPlaylistGuard].
 * 2. Fetches user top tracks & reads [RX] Songs I Hear Too Much (read-only for tracks!).
 * 3. Indexes personal playlists only when needed (using cached directory & track metadata).
 * 4. Generates [RX] Radio with 1-call artist fallback and a 3-consecutive-429 circuit breaker.
 * 5. Generates [RX] Master (dedup -> weight filter -> truncate masterSongsLimit -> integrate Radio -> shuffle).
 * 6. Writes managed playlists atomically (PUT first 100, POST remainder) & uploads cover art.
 * 7. Produces verbose timestamped logs and smooth progress updates across every phase.
 */
class PlaylistProcessor(
    private val gateway: SpotifyGateway,
    private val coverProvider: suspend (ManagedPlaylistRole) -> ByteArray? = { null },
    private val random: Random = Random.Default
) {
    private val _progress = MutableStateFlow(ProcessingProgress())
    val progress: StateFlow<ProcessingProgress> = _progress.asStateFlow()

    suspend fun runFullPrescription(
        settings: AppSettings,
        trigger: String = "Manual",
        onProgressUpdate: (ProcessingProgress) -> Unit = {}
    ): ProcessingResult {
        val startedAt = System.currentTimeMillis()
        val logs = mutableListOf<String>()
        val warnings = mutableListOf<String>()
        gateway.resetApiCallCount()

        var currentStage = "Starting"
        var currentPercent = 0.02f

        fun timestampPrefix(): String =
            "[${LocalDateTime.now().format(LOG_TIME_FORMAT)}]"

        fun log(message: String) {
            val stamped = "${timestampPrefix()} $message"
            synchronized(logs) {
                logs += stamped
                if (logs.size > MAX_LOG_LINES) logs.removeAt(0)
            }
        }

        fun logSnapshot(): List<String> = synchronized(logs) { logs.toList() }

        fun emit(stage: String, detail: String, percent: Float, logLine: String? = null) {
            currentStage = stage
            currentPercent = percent.coerceIn(currentPercent, 0.99f)
            if (logLine != null) log(logLine)
            val snap = ProcessingProgress(
                isRunning = true,
                stage = stage,
                detail = detail,
                percent = currentPercent,
                logs = logSnapshot()
            )
            _progress.value = snap
            onProgressUpdate(snap)
        }

        gateway.setDiagnosticLogger { msg ->
            log("  [API] $msg")
            val snap = ProcessingProgress(
                isRunning = true,
                stage = currentStage,
                detail = msg,
                percent = currentPercent,
                logs = logSnapshot()
            )
            _progress.value = snap
            onProgressUpdate(snap)
        }

        val masterName = settings.global.playlistNameFor(ManagedPlaylistRole.MASTER)
        val radioName = settings.global.playlistNameFor(ManagedPlaylistRole.RADIO)
        val tooMuchName = settings.global.playlistNameFor(ManagedPlaylistRole.TOO_MUCH)

        return try {
            emit("Connecting", "Checking Spotify profile…", 0.03f, "Starting PlaylistRX run ($trigger)")
            val user = gateway.getCurrentUser()
            val guard = ManagedPlaylistGuard(user.id)
            emit(
                "Preparing Playlists",
                "Loading playlist directory…",
                0.05f,
                "Authenticated as ${user.displayName} (${user.id}) · API calls: ${gateway.apiCallCount}"
            )

            // Fetch playlist directory ONCE (cached inside SpotifyApiClient for the whole run)
            val allUserPlaylists = runCatching { gateway.getAllUserPlaylists() }.getOrElse { err ->
                log("Warning: failed to load playlist directory (${err.message})")
                emptyList()
            }
            log("Loaded playlist directory: ${allUserPlaylists.size} playlists · API calls: ${gateway.apiCallCount}")

            emit("Preparing Playlists", "Checking $masterName…", 0.07f, "Ensuring $masterName")
            val masterId = gateway.getOrCreateManagedPlaylist(
                role = ManagedPlaylistRole.MASTER,
                name = masterName,
                description = ManagedPlaylistRole.MASTER.playlistDescription,
                guard = guard
            )
            emit("Preparing Playlists", "Checking $tooMuchName…", 0.09f, "Ensuring $tooMuchName")
            val tooMuchId = gateway.getOrCreateManagedPlaylist(
                role = ManagedPlaylistRole.TOO_MUCH,
                name = tooMuchName,
                description = ManagedPlaylistRole.TOO_MUCH.playlistDescription,
                guard = guard
            )
            emit("Preparing Playlists", "Checking $radioName…", 0.11f, "Ensuring $radioName")
            val radioId = gateway.getOrCreateManagedPlaylist(
                role = ManagedPlaylistRole.RADIO,
                name = radioName,
                description = ManagedPlaylistRole.RADIO.playlistDescription,
                guard = guard
            )

            val masterEffective = settings.resolveFor(ManagedPlaylistRole.MASTER)
            val radioEffective = settings.resolveFor(ManagedPlaylistRole.RADIO)
            val tooMuchEffective = settings.resolveFor(ManagedPlaylistRole.TOO_MUCH)

            // Fetch top 200 tracks (fixed tiers: Top 50 / 100 / 200)
            val topTracksByRange = mutableMapOf<String, List<String>>()
            val requestedRanges = listOf(masterEffective, radioEffective, tooMuchEffective)
                .groupBy { it.topTracksTimeRange.apiValue }
            val topTracksLimit = WeightCalculator.TOP_TIER_3_MAX_RANK
            requestedRanges.entries.forEachIndexed { idx, (rangeApi, _) ->
                val frac = 0.12f + 0.05f * ((idx + 1).toFloat() / requestedRanges.size.coerceAtLeast(1))
                emit(
                    "Reading History",
                    "Fetching your top $topTracksLimit tracks ($rangeApi)…",
                    frac,
                    "Fetching top $topTracksLimit tracks ($rangeApi)"
                )
                topTracksByRange[rangeApi] = gateway.getUserTopTracks(topTracksLimit, rangeApi)
                log("Fetched ${topTracksByRange[rangeApi]?.size ?: 0} top tracks ($rangeApi) · API calls: ${gateway.apiCallCount}")
            }
            fun topPositionsFor(eff: EffectivePlaylistSettings): Map<String, Int> =
                topTracksByRange[eff.topTracksTimeRange.apiValue]
                    .orEmpty()
                    .take(topTracksLimit)
                    .withIndex()
                    .associate { (idx, tid) -> tid to idx }

            val masterTopPositions = topPositionsFor(masterEffective)
            val radioTopPositions = topPositionsFor(radioEffective)
            val tooMuchTopPositions = topPositionsFor(tooMuchEffective)

            // Read "Songs I Hear Too Much" (STRICTLY READ-ONLY for tracks)
            emit("Analyzing Overplayed", "Reading $tooMuchName…", 0.18f, "Reading $tooMuchName")
            val tooMuchRawIds = gateway.getPlaylistTracks(tooMuchId) { fetched ->
                emit("Analyzing Overplayed", "Read $fetched tracks from $tooMuchName…", 0.20f)
            }
            val tooMuchCounts = linkedMapOf<String, Int>()
            for (tid in tooMuchRawIds) {
                tooMuchCounts[tid] = (tooMuchCounts[tid] ?: 0) + 1
            }
            val uniqueTooMuchIds = tooMuchCounts.keys.toList()
            val tooMuchInfo = if (uniqueTooMuchIds.isNotEmpty()) {
                gateway.getTracksInfo(uniqueTooMuchIds) { done, total ->
                    val frac = 0.20f + 0.03f * (done.toFloat() / total.coerceAtLeast(1))
                    emit("Analyzing Overplayed", "Track info $done/$total", frac)
                }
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

            log(
                "Songs I Hear Too Much: ${tooMuchRawIds.size} entries (${uniqueTooMuchIds.size} unique, " +
                    "${artistTooMuchCounts.size} artists, ${ignoredOverplayed.size} ignored) · API calls: ${gateway.apiCallCount}"
            )
            if (masterAutoBlacklist.isNotEmpty() && masterEffective.artistBlacklistEnabled) {
                log("Auto-blacklisted artists (${masterEffective.weighting.artistBlacklistMinSongs}+ songs): ${masterAutoBlacklist.joinToString(", ")}")
            }

            // 0. Index user's personal playlists ONLY if any role uses a different base weight for unplaylisted songs
            val playlistTracksCache = linkedMapOf<String, List<String>>()
            playlistTracksCache[tooMuchId] = tooMuchRawIds

            val needsPersonalIndex = listOf(masterEffective, radioEffective, tooMuchEffective).any {
                it.weighting.notInUserPlaylistsBaseWeight != it.weighting.baseWeight
            }
            val userPlaylistTrackIds: Set<String>? = if (needsPersonalIndex) {
                val personalPlaylists = allUserPlaylists
                    .filter { isPersonalUserPlaylist(it, user.id) }
                    .filter { it.trackCount > 0 || !playlistTracksCache.containsKey(it.id) }
                val indexed = linkedSetOf<String>()
                emit(
                    "Indexing Playlists",
                    "Scanning ${personalPlaylists.size} personal playlists…",
                    0.24f,
                    "Indexing ${personalPlaylists.size} personal playlists for unplaylisted-song weight"
                )
                personalPlaylists.forEachIndexed { idx, pl ->
                    val frac = 0.24f + 0.11f * ((idx + 1).toFloat() / personalPlaylists.size.coerceAtLeast(1))
                    if (pl.trackCount == 0) {
                        log("  Skipping empty playlist: ${pl.name}")
                        emit("Indexing Playlists", "Checked ${idx + 1}/${personalPlaylists.size}: ${pl.name} (empty)", frac)
                        return@forEachIndexed
                    }
                    emit("Indexing Playlists", "Scanning ${idx + 1}/${personalPlaylists.size}: ${pl.name}", frac)
                    val tracks = playlistTracksCache.getOrPut(pl.id) {
                        runCatching { gateway.getPlaylistTracks(pl.id) }.getOrElse { err ->
                            log("  Warning: failed to read '${pl.name}' (${err.message})")
                            emptyList()
                        }
                    }
                    indexed.addAll(tracks)
                    log("  Indexed ${pl.name}: ${tracks.size} tracks")
                }
                log("Personal playlist index complete: ${indexed.size} unique tracks · API calls: ${gateway.apiCallCount}")
                indexed
            } else {
                log("Skipping personal playlist scan (not-in-playlists base weight matches base weight)")
                emit("Indexing Playlists", "Personal playlist scan skipped", 0.35f)
                null
            }

            // 1. Fetch source playlists helper (cached across Radio fallback and Master generation)
            val sourcePlaylistNames = masterEffective.playlistsToInclude.ifEmpty { listOf("Liked Songs") }
            val cachedSourceTracks = linkedMapOf<String, List<String>>()
            suspend fun loadSourceTracks(baseFrac: Float = 0.35f, spanFrac: Float = 0.09f): List<String> {
                if (cachedSourceTracks.isEmpty()) {
                    sourcePlaylistNames.forEachIndexed { idx, name ->
                        val startF = baseFrac + spanFrac * (idx.toFloat() / sourcePlaylistNames.size.coerceAtLeast(1))
                        val endF = baseFrac + spanFrac * ((idx + 1).toFloat() / sourcePlaylistNames.size.coerceAtLeast(1))
                        emit(
                            "Reading Sources",
                            "Loading $name (${idx + 1}/${sourcePlaylistNames.size})…",
                            startF,
                            "Reading source: $name"
                        )
                        val tracks = if (name.equals("Liked Songs", ignoreCase = true)) {
                            gateway.getLikedTracks { fetched ->
                                val micro = (fetched / 500f).coerceAtMost(0.9f)
                                emit("Reading Sources", "Liked Songs: $fetched tracks loaded…", startF + (endF - startF) * micro)
                            }
                        } else {
                            val pid = gateway.findPlaylistIdByName(name)
                            if (pid != null) {
                                playlistTracksCache.getOrPut(pid) {
                                    gateway.getPlaylistTracks(pid) { fetched ->
                                        val micro = (fetched / 500f).coerceAtMost(0.9f)
                                        emit("Reading Sources", "$name: $fetched tracks loaded…", startF + (endF - startF) * micro)
                                    }
                                }
                            } else {
                                warnings += "Playlist '$name' was not found"
                                log("  Warning: source playlist '$name' not found")
                                emptyList()
                            }
                        }
                        cachedSourceTracks[name] = tracks
                        emit("Reading Sources", "Loaded $name (${tracks.size} tracks)", endF)
                        log("  $name: ${tracks.size} tracks")
                    }
                    log("Sources loaded (${cachedSourceTracks.values.sumOf { it.size }} total refs) · API calls: ${gateway.apiCallCount}")
                }
                return cachedSourceTracks.values.flatten()
            }

            // 2. Generate [RX] Radio FIRST (mirrors PlaylistRX.py)
            emit("Preparing Radio", "Gathering seeds for $radioName…", 0.44f, "Preparing $radioName…")
            val radioTrackIds = mutableListOf<String>()
            val radioTrackMetadataCache = linkedMapOf<String, TrackMetadata>()
            radioTrackMetadataCache.putAll(tooMuchInfo)

            emit("Preparing Radio", "Reading seed tracks from $masterName…", 0.46f)
            var seedTrackIds = playlistTracksCache.getOrPut(masterId) {
                gateway.getPlaylistTracks(masterId)
            }
            if (seedTrackIds.isEmpty()) {
                log("Master playlist is empty — seeding Radio from source playlists")
                seedTrackIds = loadSourceTracks(baseFrac = 0.46f, spanFrac = 0.02f)
            }
            val seedUniqueIds = seedTrackIds.distinct()
            log("Resolving metadata for ${seedUniqueIds.size} Radio seed tracks…")
            val seedInfo = if (seedUniqueIds.isNotEmpty()) {
                gateway.getTracksInfo(seedUniqueIds) { done, total ->
                    val frac = 0.46f + 0.02f * (done.toFloat() / total.coerceAtLeast(1))
                    emit("Preparing Radio", "Seed metadata $done/$total", frac)
                }
            } else emptyMap()
            radioTrackMetadataCache.putAll(seedInfo)
            log("Seed metadata ready (${seedInfo.size}/${seedUniqueIds.size}) · API calls: ${gateway.apiCallCount}")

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
            log("Selected ${chosenArtistIds.size} seed artists from ${artistIdToName.size} unique artists for Radio")

            var radioFilteredOut = 0
            var radioBlacklistedArtists = 0
            var radioErrors = 0
            var consecutiveRateLimits = 0
            val radioRejected = mutableListOf<RejectedTrackEntry>()
            val masterRejected = mutableListOf<RejectedTrackEntry>()

            for ((idx, artistId) in chosenArtistIds.withIndex()) {
                val artistName = artistIdToName[artistId] ?: "Unknown"
                val progressFrac = 0.48f + 0.26f * ((idx + 1).toFloat() / chosenArtistIds.size.coerceAtLeast(1))
                emit(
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
                    radioBlacklistedArtists++
                    val reason = if (matchedAutoBl != null) {
                        "Auto-blacklisted artist '$matchedAutoBl' (${radioEffective.weighting.artistBlacklistMinSongs}+ songs in Songs I Hear Too Much)"
                    } else {
                        "Manual artist blacklist match ('$matchedManualBl')"
                    }
                    log("  Radio skipped blacklisted artist (${idx + 1}/${chosenArtistIds.size}): $artistName")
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
                    continue
                }

                val topSongs = try {
                    val fetched = gateway.getArtistTopTracks(artistId, artistName, settings.radio.artistTopTracksMarket)
                    consecutiveRateLimits = 0
                    fetched
                } catch (e: SpotifyApiException) {
                    radioErrors++
                    if (e.statusCode == 429) {
                        consecutiveRateLimits++
                        warnings += "Rate limited on artist $artistName (429)"
                        log("  Rate limit (429) for $artistName ($consecutiveRateLimits/$MAX_CONSECUTIVE_429S): ${e.message}")
                        if (consecutiveRateLimits >= MAX_CONSECUTIVE_429S) {
                            val stopMsg = "Stopping Radio artist lookups early after $MAX_CONSECUTIVE_429S consecutive 429 rate limits (kept ${radioTrackIds.size} tracks)"
                            warnings += stopMsg
                            log("  $stopMsg")
                            emit("Generating Radio", "Rate limited — finishing Radio with ${radioTrackIds.size} tracks", 0.74f)
                            break
                        }
                    } else {
                        warnings += "Could not load tracks for $artistName: HTTP ${e.statusCode}"
                        log("  Warning: failed tracks for $artistName (HTTP ${e.statusCode}: ${e.message})")
                    }
                    emptyList()
                } catch (e: Exception) {
                    radioErrors++
                    warnings += "Could not load tracks for $artistName: ${e.message}"
                    log("  Warning: failed tracks for $artistName (${e.message})")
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

                if (idx == 0 || (idx + 1) % 10 == 0 || idx + 1 == chosenArtistIds.size) {
                    log(
                        "  Radio progress ${idx + 1}/${chosenArtistIds.size}: $artistName " +
                            "(${radioTrackIds.size} tracks queued, API calls: ${gateway.apiCallCount})"
                    )
                }
            }

            if (consecutiveRateLimits >= MAX_CONSECUTIVE_429S) {
                log("Radio lookup loop exited early due to Spotify rate limiting")
            }
            log(
                "Radio pool ready: ${radioTrackIds.size} tracks, $radioFilteredOut weight-filtered, " +
                    "$radioBlacklistedArtists blacklisted artists, $radioErrors errors"
            )

            val finalRadioTracks = radioTrackIds.toMutableList().also { it.shuffle(random) }
            emit("Updating Radio", "Writing ${finalRadioTracks.size} tracks to $radioName…", 0.74f)
            gateway.replaceManagedPlaylistTracks(radioId, finalRadioTracks, guard) { written, total ->
                val frac = 0.74f + 0.04f * (written.toFloat() / total.coerceAtLeast(1))
                emit("Updating Radio", "Saved $written/$total tracks to $radioName", frac)
            }
            log("Updated $radioName with ${finalRadioTracks.size} tracks · API calls: ${gateway.apiCallCount}")

            // 3. Generate [RX] Master
            emit("Generating Master", "Collecting tracks from source playlists…", 0.78f, "Generating $masterName…")
            val rawMasterIds = loadSourceTracks(baseFrac = 0.78f, spanFrac = 0.04f)
            val uniqueSourceIds = rawMasterIds.distinct()
            val missingIds = uniqueSourceIds.filterNot { radioTrackMetadataCache.containsKey(it) }
            if (missingIds.isNotEmpty()) {
                log("Resolving metadata for ${missingIds.size} uncached Master tracks…")
                val fetched = gateway.getTracksInfo(missingIds) { done, total ->
                    val frac = 0.82f + 0.03f * (done.toFloat() / total.coerceAtLeast(1))
                    emit("Fetching Metadata", "Track info $done/$total", frac)
                }
                radioTrackMetadataCache.putAll(fetched)
            } else {
                log("All ${uniqueSourceIds.size} Master source tracks resolved from cache (0 extra API calls)")
            }

            emit("Generating Master", "Applying weights & filters to ${uniqueSourceIds.size} tracks…", 0.85f)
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
                val mixCap = settings.master.radioSongsToMixIntoMaster
                val radioToMix = when {
                    mixCap == null || mixCap >= finalRadioTracks.size -> finalRadioTracks
                    mixCap <= 0 -> emptyList()
                    else -> finalRadioTracks.shuffled(random).take(mixCap)
                }
                if (radioToMix.isEmpty()) {
                    log("Radio mix cap is 0 — skipping Radio tracks in $masterName")
                } else {
                    log("Mixing ${radioToMix.size} of ${finalRadioTracks.size} Radio tracks into $masterName")
                    finalMasterTracks.addAll(radioToMix)
                    if (settings.master.shuffleMaster) {
                        finalMasterTracks.shuffle(random)
                    }
                }
            }

            emit("Updating Master", "Writing ${finalMasterTracks.size} tracks to $masterName…", 0.86f)
            gateway.replaceManagedPlaylistTracks(masterId, finalMasterTracks, guard) { written, total ->
                val frac = 0.86f + 0.06f * (written.toFloat() / total.coerceAtLeast(1))
                emit("Updating Master", "Saved $written/$total tracks to $masterName", frac)
            }
            log("Updated $masterName with ${finalMasterTracks.size} tracks · API calls: ${gateway.apiCallCount}")

            // 3b. Stamp Master & Radio descriptions with last updated time (never modifies Songs I Hear Too Much)
            val runTimestamp = LocalDateTime.now()
            listOf(
                ManagedPlaylistRole.MASTER to masterId,
                ManagedPlaylistRole.RADIO to radioId
            ).forEach { (role, pid) ->
                val desc = buildSpotifyDescription(role, runTimestamp)
                try {
                    gateway.updateManagedPlaylistDescription(pid, desc, guard)
                    log("Updated Spotify description for ${settings.global.playlistNameFor(role)}")
                } catch (e: Exception) {
                    warnings += "Description update failed for ${role.shortTitle}: ${e.message}"
                    log("Warning: description update failed for ${role.shortTitle}: ${e.message}")
                }
            }

            // 4. Upload custom playlist cover art if enabled
            if (settings.global.assignPlaylistCovers) {
                val coverTargets = listOf(
                    ManagedPlaylistRole.MASTER to masterId,
                    ManagedPlaylistRole.RADIO to radioId,
                    ManagedPlaylistRole.TOO_MUCH to tooMuchId
                )
                coverTargets.forEachIndexed { idx, (role, pid) ->
                    val frac = 0.92f + 0.05f * ((idx + 1).toFloat() / coverTargets.size)
                    emit("Applying Covers", "Updating cover ${idx + 1}/${coverTargets.size}: ${role.shortTitle}", frac)
                    val bytes = runCatching { coverProvider(role) }.getOrNull() ?: return@forEachIndexed
                    try {
                        gateway.uploadManagedPlaylistCover(pid, bytes, guard)
                        log("Applied cover icon to ${settings.global.playlistNameFor(role)}")
                    } catch (e: Exception) {
                        warnings += "Cover upload failed for ${role.shortTitle}: ${e.message}"
                        log("Warning: cover upload failed for ${role.shortTitle}: ${e.message}")
                    }
                }
            }

            // 5. Build snapshots using cached metadata (only fetching any truly missing IDs)
            emit("Finishing", "Building playlist snapshots…", 0.98f)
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

            log("Run complete in ${(nowMs - startedAt) / 1000}s · ${gateway.apiCallCount} total API calls")
            val finalLogs = logSnapshot()
            _progress.value = ProcessingProgress(
                isRunning = false,
                stage = "Complete",
                detail = "${finalMasterTracks.size} Master · ${finalRadioTracks.size} Radio",
                percent = 1f,
                logs = finalLogs
            )

            ProcessingResult(
                record = record,
                snapshots = mapOf(
                    ManagedPlaylistRole.MASTER.name to masterSnapshot,
                    ManagedPlaylistRole.RADIO.name to radioSnapshot,
                    ManagedPlaylistRole.TOO_MUCH.name to tooMuchSnapshot
                ),
                userProfile = user,
                logs = finalLogs
            )
        } catch (e: Exception) {
            log("Error: ${e.message ?: e::class.simpleName}")
            _progress.value = ProcessingProgress(
                isRunning = false,
                stage = "Failed",
                detail = e.message ?: "Unexpected error",
                percent = 0f,
                logs = logSnapshot()
            )
            throw e
        } finally {
            gateway.setDiagnosticLogger(null)
        }
    }

    /**
     * Read-only sync of the current 3 [RX] playlists and weights without modifying Spotify.
     */
    suspend fun syncCurrentPlaylists(settings: AppSettings): Triple<SpotifyUserProfile, Map<String, PlaylistSnapshot>, List<String>> {
        val logs = mutableListOf<String>()
        gateway.resetApiCallCount()
        val user = gateway.getCurrentUser()
        val nowMs = System.currentTimeMillis()
        fun syncStamp(): String = "[${LocalDateTime.now().format(LOG_TIME_FORMAT)}]"
        logs += "${syncStamp()} Syncing current playlists for ${user.displayName}…"

        val topIds = gateway.getUserTopTracks(WeightCalculator.TOP_TIER_3_MAX_RANK, settings.global.topTracksTimeRange.apiValue)
        val topPositions = topIds.withIndex().associate { (idx, tid) -> tid to idx }

        val masterName = settings.global.playlistNameFor(ManagedPlaylistRole.MASTER)
        val radioName = settings.global.playlistNameFor(ManagedPlaylistRole.RADIO)
        val tooMuchName = settings.global.playlistNameFor(ManagedPlaylistRole.TOO_MUCH)

        val allUserPlaylists = runCatching { gateway.getAllUserPlaylists() }.getOrDefault(emptyList())

        val masterId = gateway.findPlaylistIdByName(masterName)
        val radioId = gateway.findPlaylistIdByName(radioName)
        val tooMuchId = gateway.findPlaylistIdByName(tooMuchName)

        val masterTracks = if (masterId != null) gateway.getPlaylistTracks(masterId) else emptyList()
        val radioTracks = if (radioId != null) gateway.getPlaylistTracks(radioId) else emptyList()
        val tooMuchTracks = if (tooMuchId != null) gateway.getPlaylistTracks(tooMuchId) else emptyList()

        val masterEff = settings.resolveFor(ManagedPlaylistRole.MASTER)
        val radioEff = settings.resolveFor(ManagedPlaylistRole.RADIO)
        val tooMuchEff = settings.resolveFor(ManagedPlaylistRole.TOO_MUCH)

        val needsPersonalIndex = listOf(masterEff, radioEff, tooMuchEff).any {
            it.weighting.notInUserPlaylistsBaseWeight != it.weighting.baseWeight
        }
        val userPlaylistTrackIds: Set<String>? = if (needsPersonalIndex) {
            val personalPlaylists = allUserPlaylists
                .filter { isPersonalUserPlaylist(it, user.id) }
                .filter { it.trackCount > 0 }
            val indexed = linkedSetOf<String>()
            personalPlaylists.forEach { pl ->
                val tracks = when (pl.id) {
                    masterId -> masterTracks
                    radioId -> radioTracks
                    tooMuchId -> tooMuchTracks
                    else -> runCatching { gateway.getPlaylistTracks(pl.id) }.getOrDefault(emptyList())
                }
                indexed.addAll(tracks)
            }
            indexed
        } else null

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

        val snapshots = mapOf(
            ManagedPlaylistRole.MASTER.name to buildSnapshot(
                role = ManagedPlaylistRole.MASTER,
                playlistId = masterId,
                name = masterName,
                description = if (masterId != null) ManagedPlaylistRole.MASTER.playlistDescription else "Not created yet — tap Run Now",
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
                description = if (radioId != null) ManagedPlaylistRole.RADIO.playlistDescription else "Not created yet — tap Run Now",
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
                description = if (tooMuchId != null) ManagedPlaylistRole.TOO_MUCH.playlistDescription else "Not created yet — tap Run Now",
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
        logs += "${syncStamp()} Synced ${masterTracks.size} Master · ${radioTracks.size} Radio · ${tooMuchTracks.size} Songs I Hear Too Much (${gateway.apiCallCount} API calls)"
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
        private const val MAX_LOG_LINES = 600
        private const val MAX_CONSECUTIVE_429S = 3
        private val LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("MM/dd h:mm:ss a")

        private val DESCRIPTION_TIME_FORMAT: DateTimeFormatter =
            DateTimeFormatter.ofPattern("h:mm a, M.d.yy", Locale.US)

        fun buildSpotifyDescription(
            role: ManagedPlaylistRole,
            now: LocalDateTime = LocalDateTime.now()
        ): String = "${role.playlistDescription}. Last updated by PlaylistRX: ${now.format(DESCRIPTION_TIME_FORMAT)}"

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
