package com.playlistrx.app.data.spotify

import android.util.Base64
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.SpotifyUserProfile
import com.playlistrx.app.domain.TrackMetadata
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.net.URLEncoder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class SpotifyApiException(
    val statusCode: Int,
    override val message: String
) : Exception("Spotify API HTTP $statusCode: $message")

/**
 * OkHttp + kotlinx.serialization Spotify Web API client optimized for minimal API usage:
 * - Caches the user's playlist directory per run (eliminating repeated /me/playlists scans).
 * - Harvests TrackMetadata directly from playlist, liked, top-track, and artist responses
 *   so getTracksInfo() usually requires 0 extra API calls.
 * - Remembers restricted/legacy endpoint variants across calls (avoids repeated 403/404 probes).
 * - Uses 1-call artist search fallback when /artists/{id}/top-tracks is restricted on newer apps.
 * - Replaces managed playlist tracks atomically (first 100 via PUT, remaining batches via POST).
 * - Emits verbose diagnostic events for retries, fallbacks, and rate limits; fast-fails on long 429s.
 * - Enforces strict write safety via [ManagedPlaylistGuard].
 */
class SpotifyApiClient(
    private val authManager: SpotifyAuthManager? = null,
    private val clientIdProvider: suspend () -> String,
    private val baseUrl: String = "https://api.spotify.com/v1",
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(25, TimeUnit.SECONDS)
        .readTimeout(45, TimeUnit.SECONDS)
        .writeTimeout(45, TimeUnit.SECONDS)
        .build(),
    private val tokenProvider: (suspend (clientId: String, forceRefresh: Boolean) -> String)? = null
) : SpotifyGateway {

    private val json = Json { ignoreUnknownKeys = true }
    private val counter = AtomicInteger(0)
    private var cachedUserId: String? = null

    @Volatile
    private var diagnosticLogger: ((String) -> Unit)? = null

    // Per-run caches (cleared on resetApiCallCount)
    @Volatile
    private var playlistDirectoryCache: MutableList<FoundPlaylist>? = null
    private val trackMetadataCache = ConcurrentHashMap<String, TrackMetadata>()

    // Endpoint capability flags (persisted across calls on this client instance)
    @Volatile
    private var useLegacyPlaylistItems = false
    @Volatile
    private var useLegacyPlaylistWrites = false
    @Volatile
    private var artistTopTracksRestricted = false
    @Volatile
    private var batchTracksRestricted = false

    override val apiCallCount: Int
        get() = counter.get()

    override fun resetApiCallCount() {
        counter.set(0)
        playlistDirectoryCache = null
        trackMetadataCache.clear()
    }

    override fun setDiagnosticLogger(logger: ((String) -> Unit)?) {
        diagnosticLogger = logger
    }

    private fun diag(message: String) {
        diagnosticLogger?.invoke(message)
    }

    override suspend fun getCurrentUser(): SpotifyUserProfile {
        val obj = executeJson("GET", "$baseUrl/me")
        val id = obj.str("id") ?: throw SpotifyApiException(500, "Missing user id in /me response")
        cachedUserId = id
        val avatar = obj.arr("images")?.firstOrNull()?.jsonObject?.str("url")
        return SpotifyUserProfile(
            id = id,
            displayName = obj.str("display_name")?.takeIf { it.isNotBlank() } ?: id,
            email = obj.str("email"),
            avatarUrl = avatar
        )
    }

    private suspend fun loadPlaylistDirectory(): MutableList<FoundPlaylist> {
        playlistDirectoryCache?.let { return it }

        val entries = mutableListOf<FoundPlaylist>()
        var nextUrl: String? = "$baseUrl/me/playlists?limit=50"
        var page = 0
        while (nextUrl != null) {
            page++
            val obj = executeJson("GET", nextUrl)
            val items = obj.arr("items") ?: break
            for (el in items) {
                val item = el as? JsonObject ?: continue
                val id = item.str("id") ?: continue
                val name = item.str("name") ?: continue
                val count = item.obj("tracks")?.int("total")
                    ?: item.obj("items")?.int("total")
                    ?: 0
                val ownerId = item.obj("owner")?.str("id").orEmpty()
                val desc = item.str("description").orEmpty()
                entries += FoundPlaylist(
                    id = id,
                    name = name,
                    ownerId = ownerId,
                    trackCount = count,
                    description = desc
                )
            }
            nextUrl = obj.str("next")
        }
        diag("Cached playlist directory (${entries.size} playlists across $page page(s))")
        playlistDirectoryCache = entries
        return entries
    }

    override suspend fun getAllUserPlaylists(): List<PlaylistSummaryOption> {
        return loadPlaylistDirectory().map {
            PlaylistSummaryOption(
                id = it.id,
                name = it.name,
                trackCount = it.trackCount,
                ownerId = it.ownerId
            )
        }
    }

    override suspend fun findPlaylistIdByName(name: String): String? {
        return findPlaylistByName(name)?.id
    }

    private suspend fun findPlaylistByName(name: String): FoundPlaylist? {
        return loadPlaylistDirectory().firstOrNull { it.name == name }
    }

    override suspend fun getOrCreateManagedPlaylist(
        role: ManagedPlaylistRole,
        name: String,
        description: String,
        guard: ManagedPlaylistGuard
    ): String {
        val existing = findPlaylistByName(name)
        if (existing != null) {
            guard.register(role, existing.id, existing.name, existing.ownerId)
            if (existing.description.trim() != description.trim()) {
                runCatching {
                    guard.requireCoverWriteAllowed(existing.id)
                    val updateBody = buildJsonObject {
                        put("description", description)
                    }.toString()
                    executeJson("PUT", "$baseUrl/playlists/${encode(existing.id)}", updateBody)
                    playlistDirectoryCache?.let { list ->
                        val idx = list.indexOfFirst { it.id == existing.id }
                        if (idx >= 0) list[idx] = existing.copy(description = description)
                    }
                    diag("Updated Spotify description for '$name'")
                }.onFailure { err ->
                    diag("Could not update description for '$name': ${err.message}")
                }
            }
            return existing.id
        }

        val userId = cachedUserId ?: getCurrentUser().id
        val bodyJson = buildJsonObject {
            put("name", name)
            put("public", false)
            put("description", description)
        }.toString()

        // Prefer 2025/2026 endpoint POST /me/playlists, fallback to /users/{id}/playlists
        val created = try {
            executeJson("POST", "$baseUrl/me/playlists", bodyJson)
        } catch (e: SpotifyApiException) {
            if (e.statusCode == 404 || e.statusCode == 405) {
                diag("POST /me/playlists returned HTTP ${e.statusCode} — falling back to /users/{id}/playlists")
                executeJson("POST", "$baseUrl/users/${encode(userId)}/playlists", bodyJson)
            } else throw e
        }

        val id = created.str("id")
            ?: throw SpotifyApiException(500, "Created playlist '$name' missing id")
        val actualName = created.str("name") ?: name
        val ownerId = created.obj("owner")?.str("id") ?: userId
        guard.register(role, id, actualName, ownerId)
        playlistDirectoryCache?.add(
            FoundPlaylist(
                id = id,
                name = actualName,
                ownerId = ownerId,
                trackCount = 0,
                description = description
            )
        )
        return id
    }

    override suspend fun getPlaylistTracks(playlistId: String): List<String> =
        getPlaylistTracks(playlistId) {}

    override suspend fun getPlaylistTracks(
        playlistId: String,
        onBatch: (fetched: Int) -> Unit
    ): List<String> {
        val trackIds = mutableListOf<String>()
        val encodedId = encode(playlistId)
        val initialSegment = if (useLegacyPlaylistItems) "tracks" else "items"
        var nextUrl: String? =
            "$baseUrl/playlists/$encodedId/$initialSegment?limit=100&additional_types=track"
        var triedLegacy = useLegacyPlaylistItems

        while (nextUrl != null) {
            val obj = try {
                executeJson("GET", nextUrl)
            } catch (e: SpotifyApiException) {
                if (!triedLegacy && (e.statusCode == 404 || e.statusCode == 400 || e.statusCode == 405)) {
                    triedLegacy = true
                    useLegacyPlaylistItems = true
                    diag("Playlist /items returned HTTP ${e.statusCode} — switching to /tracks endpoint")
                    nextUrl = "$baseUrl/playlists/$encodedId/tracks?limit=100&additional_types=track"
                    executeJson("GET", nextUrl)
                } else throw e
            }

            val items = obj.arr("items") ?: break
            for (el in items) {
                val itemObj = el as? JsonObject ?: continue
                // 2026 API uses "item", legacy uses "track"
                val trackObj = itemObj.obj("track") ?: itemObj.obj("item") ?: continue
                val id = trackObj.str("id") ?: continue
                val type = trackObj.str("type")
                if (type == null || type == "track") {
                    trackIds += id
                    parseTrackMetadata(trackObj)?.let { meta ->
                        trackMetadataCache[meta.id] = meta
                    }
                }
            }
            onBatch(trackIds.size)
            nextUrl = obj.str("next")
        }
        return trackIds
    }

    override suspend fun getLikedTracks(onBatch: (fetched: Int) -> Unit): List<String> {
        val trackIds = mutableListOf<String>()
        var offset = 0
        while (true) {
            val obj = executeJson("GET", "$baseUrl/me/tracks?limit=50&offset=$offset")
            val items = obj.arr("items") ?: break
            if (items.isEmpty()) break
            for (el in items) {
                val trackObj = (el as? JsonObject)?.obj("track") ?: continue
                val id = trackObj.str("id") ?: continue
                trackIds += id
                parseTrackMetadata(trackObj)?.let { meta ->
                    trackMetadataCache[meta.id] = meta
                }
            }
            onBatch(trackIds.size)
            if (items.size < 50 || obj.str("next") == null) break
            offset += items.size
        }
        return trackIds
    }

    override suspend fun getUserTopTracks(maxTracks: Int, timeRange: String): List<String> {
        val ids = mutableListOf<String>()
        var offset = 0
        while (offset < maxTracks) {
            val limit = minOf(50, maxTracks - offset)
            val obj = executeJson(
                "GET",
                "$baseUrl/me/top/tracks?limit=$limit&offset=$offset&time_range=${encode(timeRange)}"
            )
            val items = obj.arr("items") ?: break
            if (items.isEmpty()) break
            for (el in items) {
                val trackObj = el as? JsonObject ?: continue
                val id = trackObj.str("id") ?: continue
                ids += id
                parseTrackMetadata(trackObj)?.let { meta ->
                    trackMetadataCache[meta.id] = meta
                }
            }
            if (items.size < limit) break
            offset += limit
        }
        return ids
    }

    override suspend fun getTracksInfo(
        trackIds: List<String>,
        onProgress: (done: Int, total: Int) -> Unit
    ): Map<String, TrackMetadata> {
        val valid = trackIds.filter { it.isNotBlank() }.distinct()
        val info = linkedMapOf<String, TrackMetadata>()
        val missing = mutableListOf<String>()

        for (tid in valid) {
            val cached = trackMetadataCache[tid]
            if (cached != null) {
                info[tid] = cached
            } else {
                missing += tid
            }
        }

        if (missing.isEmpty()) {
            onProgress(valid.size, valid.size)
            return info
        }

        diag("Track metadata cache hit: ${info.size}/${valid.size} (fetching ${missing.size} missing)")
        val batchSize = 50
        var processed = info.size

        for (i in missing.indices step batchSize) {
            val batch = missing.subList(i, minOf(i + batchSize, missing.size))
            if (!batchTracksRestricted) {
                try {
                    val joined = batch.joinToString(",") { encode(it) }
                    val obj = executeJson("GET", "$baseUrl/tracks?ids=$joined")
                    val tracks = obj.arr("tracks") ?: JsonArray(emptyList())
                    for (el in tracks) {
                        val t = el as? JsonObject ?: continue
                        val parsed = parseTrackMetadata(t) ?: continue
                        trackMetadataCache[parsed.id] = parsed
                        info[parsed.id] = parsed
                    }
                    processed += batch.size
                    onProgress(processed, valid.size)
                    continue
                } catch (e: SpotifyApiException) {
                    if (e.statusCode == 403 || e.statusCode == 404) {
                        batchTracksRestricted = true
                        diag("Spotify batch /tracks?ids returned HTTP ${e.statusCode} — falling back to single-track lookups only for uncached IDs")
                    } else if (e.statusCode == 429) {
                        throw e
                    } else {
                        diag("Batch /tracks error HTTP ${e.statusCode}: ${e.message}")
                        processed += batch.size
                        onProgress(processed, valid.size)
                        continue
                    }
                } catch (e: Exception) {
                    diag("Batch /tracks error: ${e.message}")
                    processed += batch.size
                    onProgress(processed, valid.size)
                    continue
                }
            }

            // Fallback only for genuinely uncached IDs when batch /tracks is restricted
            for (tid in batch) {
                try {
                    val t = executeJson("GET", "$baseUrl/tracks/${encode(tid)}")
                    parseTrackMetadata(t)?.let {
                        trackMetadataCache[it.id] = it
                        info[it.id] = it
                    }
                } catch (e: SpotifyApiException) {
                    if (e.statusCode == 429) throw e
                    diag("Single track lookup failed for $tid (HTTP ${e.statusCode})")
                } catch (_: Exception) {
                    // Best-effort
                }
                processed++
                onProgress(processed, valid.size)
            }
        }
        return info
    }

    override suspend fun getArtistTopTracks(
        artistId: String,
        artistName: String,
        market: String
    ): List<TrackMetadata> {
        val safeMarket = market.ifBlank { "US" }

        // 1. Primary endpoint (only if not already known restricted on this Spotify app)
        if (!artistTopTracksRestricted) {
            try {
                val obj = executeJson(
                    "GET",
                    "$baseUrl/artists/${encode(artistId)}/top-tracks?market=${encode(safeMarket)}"
                )
                val tracks = obj.arr("tracks")?.mapNotNull { (it as? JsonObject)?.let(::parseTrackMetadata) }
                if (!tracks.isNullOrEmpty()) {
                    tracks.forEach { trackMetadataCache[it.id] = it }
                    return tracks
                }
            } catch (e: SpotifyApiException) {
                if (e.statusCode == 403 || e.statusCode == 404 || e.statusCode == 410) {
                    artistTopTracksRestricted = true
                    diag("Spotify /artists/{id}/top-tracks restricted (HTTP ${e.statusCode}) — switching to 1-call artist search fallback")
                } else {
                    throw e
                }
            }
        }

        // 2. Fast 1-call fallback for 2025/2026 Personal-tier apps: search tracks by artist name
        if (artistName.isNotBlank() && !artistName.equals("Unknown", ignoreCase = true)) {
            val query = encode("artist:\"$artistName\"")
            val searchTracks = try {
                val searchObj = executeJson("GET", "$baseUrl/search?q=$query&type=track&limit=10")
                searchObj.obj("tracks")?.arr("items")
                    ?.mapNotNull { (it as? JsonObject)?.let(::parseTrackMetadata) }
                    .orEmpty()
            } catch (e: SpotifyApiException) {
                if (e.statusCode == 429) throw e
                diag("Artist search fallback failed for '$artistName' (HTTP ${e.statusCode})")
                emptyList()
            } catch (e: Exception) {
                diag("Artist search fallback failed for '$artistName': ${e.message}")
                emptyList()
            }

            if (searchTracks.isNotEmpty()) {
                val exact = searchTracks.filter {
                    it.artistId == artistId || it.artistName.equals(artistName, ignoreCase = true)
                }
                val chosen = if (exact.isNotEmpty()) exact else searchTracks
                chosen.forEach { trackMetadataCache[it.id] = it }
                return chosen
            }
        }

        // 3. Minimal album fallback (at most 1 album crawled) only if search returned nothing
        try {
            val albumsObj = executeJson(
                "GET",
                "$baseUrl/artists/${encode(artistId)}/albums?include_groups=album,single&limit=2&market=${encode(safeMarket)}"
            )
            val firstAlbum = albumsObj.arr("items")?.firstOrNull() as? JsonObject ?: return emptyList()
            val albumId = firstAlbum.str("id") ?: return emptyList()
            val albumName = firstAlbum.str("name")
            val albumArt = firstAlbum.arr("images")?.firstOrNull()?.jsonObject?.str("url")
            val tracksObj = executeJson("GET", "$baseUrl/albums/${encode(albumId)}/tracks?limit=10")
            val collected = tracksObj.arr("items")?.mapNotNull { tEl ->
                val t = tEl as? JsonObject ?: return@mapNotNull null
                val id = t.str("id") ?: return@mapNotNull null
                val name = t.str("name") ?: return@mapNotNull null
                val firstArtist = t.arr("artists")?.firstOrNull()?.jsonObject
                TrackMetadata(
                    id = id,
                    name = name,
                    artistName = firstArtist?.str("name") ?: artistName,
                    artistId = firstArtist?.str("id") ?: artistId,
                    albumName = albumName,
                    albumArtUrl = albumArt,
                    durationMs = t.long("duration_ms") ?: 0L
                ).also { trackMetadataCache[it.id] = it }
            }.orEmpty()
            return collected
        } catch (e: SpotifyApiException) {
            if (e.statusCode == 429) throw e
            diag("Album fallback failed for '$artistName' (HTTP ${e.statusCode})")
            return emptyList()
        } catch (e: Exception) {
            diag("Album fallback failed for '$artistName': ${e.message}")
            return emptyList()
        }
    }

    override suspend fun clearManagedPlaylist(playlistId: String, guard: ManagedPlaylistGuard) {
        // Strict invariant: throws SecurityException for non-managed playlists or Too Much
        guard.requireTrackWriteAllowed(playlistId)
        val encodedId = encode(playlistId)
        val body = """{"uris":[]}"""
        val path = if (useLegacyPlaylistWrites) "tracks" else "items"
        try {
            executeJson("PUT", "$baseUrl/playlists/$encodedId/$path", body)
        } catch (e: SpotifyApiException) {
            if (!useLegacyPlaylistWrites && (e.statusCode == 404 || e.statusCode == 405)) {
                useLegacyPlaylistWrites = true
                diag("PUT /playlists/{id}/items returned HTTP ${e.statusCode} — switching writes to /tracks")
                executeJson("PUT", "$baseUrl/playlists/$encodedId/tracks", body)
            } else throw e
        }
    }

    override suspend fun addTracksToManagedPlaylist(
        playlistId: String,
        trackIds: List<String>,
        guard: ManagedPlaylistGuard
    ) {
        // Strict invariant: throws SecurityException for non-managed playlists or Too Much
        guard.requireTrackWriteAllowed(playlistId)
        val encodedId = encode(playlistId)
        val uris = trackIds.filter { it.isNotBlank() }.map { tid ->
            if (tid.startsWith("spotify:")) tid else "spotify:track:$tid"
        }

        for (i in uris.indices step 100) {
            val batch = uris.subList(i, minOf(i + 100, uris.size))
            val body = buildJsonObject {
                put("uris", buildJsonArray { batch.forEach { add(JsonPrimitive(it)) } })
            }.toString()

            val path = if (useLegacyPlaylistWrites) "tracks" else "items"
            try {
                executeJson("POST", "$baseUrl/playlists/$encodedId/$path", body)
            } catch (e: SpotifyApiException) {
                if (!useLegacyPlaylistWrites && (e.statusCode == 404 || e.statusCode == 405)) {
                    useLegacyPlaylistWrites = true
                    diag("POST /playlists/{id}/items returned HTTP ${e.statusCode} — switching writes to /tracks")
                    executeJson("POST", "$baseUrl/playlists/$encodedId/tracks", body)
                } else throw e
            }
        }
    }

    override suspend fun replaceManagedPlaylistTracks(
        playlistId: String,
        trackIds: List<String>,
        guard: ManagedPlaylistGuard,
        onBatch: (written: Int, total: Int) -> Unit
    ) {
        // Strict invariant: throws SecurityException for non-managed playlists or Too Much
        guard.requireTrackWriteAllowed(playlistId)
        val encodedId = encode(playlistId)
        val uris = trackIds.filter { it.isNotBlank() }.map { tid ->
            if (tid.startsWith("spotify:")) tid else "spotify:track:$tid"
        }

        val firstBatch = uris.take(100)
        val putBody = buildJsonObject {
            put("uris", buildJsonArray { firstBatch.forEach { add(JsonPrimitive(it)) } })
        }.toString()

        val initialPath = if (useLegacyPlaylistWrites) "tracks" else "items"
        try {
            executeJson("PUT", "$baseUrl/playlists/$encodedId/$initialPath", putBody)
        } catch (e: SpotifyApiException) {
            if (!useLegacyPlaylistWrites && (e.statusCode == 404 || e.statusCode == 405)) {
                useLegacyPlaylistWrites = true
                diag("PUT /playlists/{id}/items returned HTTP ${e.statusCode} — switching writes to /tracks")
                executeJson("PUT", "$baseUrl/playlists/$encodedId/tracks", putBody)
            } else throw e
        }

        var written = firstBatch.size
        onBatch(written, uris.size)

        if (uris.size > 100) {
            for (i in 100 until uris.size step 100) {
                val batch = uris.subList(i, minOf(i + 100, uris.size))
                val postBody = buildJsonObject {
                    put("uris", buildJsonArray { batch.forEach { add(JsonPrimitive(it)) } })
                }.toString()
                val path = if (useLegacyPlaylistWrites) "tracks" else "items"
                try {
                    executeJson("POST", "$baseUrl/playlists/$encodedId/$path", postBody)
                } catch (e: SpotifyApiException) {
                    if (!useLegacyPlaylistWrites && (e.statusCode == 404 || e.statusCode == 405)) {
                        useLegacyPlaylistWrites = true
                        diag("POST /playlists/{id}/items returned HTTP ${e.statusCode} — switching writes to /tracks")
                        executeJson("POST", "$baseUrl/playlists/$encodedId/tracks", postBody)
                    } else throw e
                }
                written += batch.size
                onBatch(written, uris.size)
            }
        }
    }

    override suspend fun updateManagedPlaylistDescription(
        playlistId: String,
        description: String,
        guard: ManagedPlaylistGuard
    ) {
        // Strict invariant: throws SecurityException for non-managed playlists or Songs I Hear Too Much
        guard.requireTrackWriteAllowed(playlistId)
        val body = buildJsonObject {
            put("description", JsonPrimitive(description.take(300)))
        }.toString()
        executeJson("PUT", "$baseUrl/playlists/${encode(playlistId)}", body)
    }

    override suspend fun uploadManagedPlaylistCover(
        playlistId: String,
        jpegBytes: ByteArray,
        guard: ManagedPlaylistGuard
    ) {
        // Strict invariant: ONLY allows the 3 verified [RX] playlists
        guard.requireCoverWriteAllowed(playlistId)
        val base64 = Base64.encodeToString(jpegBytes, Base64.NO_WRAP)
        if (base64.length > 262_144) {
            throw IllegalArgumentException("Cover image base64 payload exceeds Spotify 256 KB limit (${base64.length} bytes)")
        }
        val url = "$baseUrl/playlists/${encode(playlistId)}/images"
        executeRaw(
            method = "PUT",
            url = url,
            bodyString = base64,
            contentType = "image/jpeg"
        )
    }

    private suspend fun executeJson(
        method: String,
        url: String,
        jsonBody: String? = null
    ): JsonObject {
        val raw = executeRaw(method, url, jsonBody, "application/json")
        if (raw.isBlank()) return JsonObject(emptyMap())
        return runCatching { json.parseToJsonElement(raw).jsonObject }
            .getOrDefault(JsonObject(emptyMap()))
    }

    private suspend fun executeRaw(
        method: String,
        url: String,
        bodyString: String?,
        contentType: String
    ): String = withContext(Dispatchers.IO) {
        val maxRetries = 4
        var attempt = 0
        var rateLimitRetries = 0
        var forceRefresh = false

        while (attempt < maxRetries) {
            attempt++
            val clientId = clientIdProvider()
            val token = tokenProvider?.invoke(clientId, forceRefresh)
                ?: authManager?.getValidAccessToken(clientId, forceRefresh = forceRefresh)
                ?: throw SpotifyApiException(401, "No Spotify auth provider configured")
            forceRefresh = false

            val reqBody = when {
                method == "GET" || method == "DELETE" -> null
                bodyString != null -> bodyString.toRequestBody(contentType.toMediaType())
                else -> "".toRequestBody(contentType.toMediaType())
            }

            val request = Request.Builder()
                .url(url)
                .method(method, reqBody)
                .header("Authorization", "Bearer $token")
                .header("Accept", "application/json")
                .build()

            try {
                val (statusCode, isOk, retryAfterHeader, respText) = httpClient.newCall(request).execute().use { response ->
                    HttpOutcome(
                        code = response.code,
                        isSuccessful = response.isSuccessful,
                        retryAfterSec = response.header("Retry-After")?.toLongOrNull(),
                        body = response.body?.string().orEmpty()
                    )
                }

                if (isOk) {
                    counter.incrementAndGet()
                    return@withContext respText
                }

                when (statusCode) {
                    401 -> {
                        if (attempt < maxRetries) {
                            diag("HTTP 401 — refreshing Spotify access token (attempt $attempt/$maxRetries)")
                            forceRefresh = true
                            continue
                        }
                        throw SpotifyApiException(401, "Authentication expired. Please reconnect Spotify.")
                    }
                    429 -> {
                        val rawWait = retryAfterHeader ?: 2L
                        if (rawWait > MAX_INLINE_RATE_LIMIT_WAIT_SEC) {
                            diag("Spotify 429 rate limit requires waiting ${rawWait}s — aborting request to avoid hang")
                            throw SpotifyApiException(429, "Spotify rate limit active (Retry-After ${rawWait}s)")
                        }
                        rateLimitRetries++
                        if (rateLimitRetries <= MAX_RATE_LIMIT_RETRIES && attempt < maxRetries) {
                            val waitSec = rawWait.coerceIn(1L, MAX_INLINE_RATE_LIMIT_WAIT_SEC)
                            diag("Spotify rate limit (429) — waiting ${waitSec}s (retry $rateLimitRetries/$MAX_RATE_LIMIT_RETRIES)…")
                            delay(waitSec * 1000L)
                            continue
                        }
                        throw SpotifyApiException(429, "Rate limited by Spotify API")
                    }
                    503 -> {
                        if (attempt < maxRetries) {
                            diag("Spotify 503 service unavailable — waiting 5s (attempt $attempt/$maxRetries)…")
                            delay(5_000L)
                            continue
                        }
                        throw SpotifyApiException(503, "Spotify service unavailable")
                    }
                    in 500..599 -> {
                        if (attempt < maxRetries) {
                            diag("Spotify HTTP $statusCode — waiting 6s (attempt $attempt/$maxRetries)…")
                            delay(6_000L)
                            continue
                        }
                        throw SpotifyApiException(statusCode, respText.take(200))
                    }
                    else -> {
                        throw SpotifyApiException(statusCode, respText.take(220))
                    }
                }
            } catch (e: SpotifyApiException) {
                throw e
            } catch (e: IOException) {
                if (attempt >= maxRetries) {
                    throw SpotifyApiException(0, e.message ?: "Network error")
                }
                val waitMs = 1500L * attempt
                diag("Network error (${e.message ?: "IOException"}) — retrying in ${waitMs / 1000.0}s ($attempt/$maxRetries)…")
                delay(waitMs)
            }
        }
        throw SpotifyApiException(0, "Exceeded max retries ($maxRetries)")
    }

    private fun parseTrackMetadata(t: JsonObject): TrackMetadata? {
        val id = t.str("id") ?: return null
        val name = t.str("name") ?: return null
        val firstArtist = t.arr("artists")?.firstOrNull()?.jsonObject
        val artistName = firstArtist?.str("name") ?: "Unknown"
        val artistId = firstArtist?.str("id")
        val album = t.obj("album")
        val albumName = album?.str("name")
        val images = album?.arr("images")
        val artUrl = images?.lastOrNull()?.jsonObject?.str("url")
            ?: images?.firstOrNull()?.jsonObject?.str("url")
        return TrackMetadata(
            id = id,
            name = name,
            artistName = artistName,
            artistId = artistId,
            albumName = albumName,
            albumArtUrl = artUrl,
            durationMs = t.long("duration_ms") ?: 0L
        )
    }

    private data class FoundPlaylist(
        val id: String,
        val name: String,
        val ownerId: String,
        val trackCount: Int = 0,
        val description: String = ""
    )

    private data class HttpOutcome(
        val code: Int,
        val isSuccessful: Boolean,
        val retryAfterSec: Long?,
        val body: String
    )

    private fun JsonObject.str(key: String): String? =
        (this[key] as? JsonPrimitive)?.contentOrNull

    private fun JsonObject.int(key: String): Int? =
        (this[key] as? JsonPrimitive)?.intOrNull

    private fun JsonObject.long(key: String): Long? =
        (this[key] as? JsonPrimitive)?.longOrNull

    private fun JsonObject.obj(key: String): JsonObject? =
        this[key] as? JsonObject

    private fun JsonObject.arr(key: String): JsonArray? =
        this[key] as? JsonArray

    private fun encode(s: String): String = URLEncoder.encode(s, "UTF-8")

    companion object {
        private const val MAX_INLINE_RATE_LIMIT_WAIT_SEC = 30L
        private const val MAX_RATE_LIMIT_RETRIES = 2
    }
}
