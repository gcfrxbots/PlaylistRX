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
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.net.URLEncoder
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class SpotifyApiException(
    val statusCode: Int,
    override val message: String
) : Exception("Spotify API HTTP $statusCode: $message")

/**
 * OkHttp + kotlinx.serialization Spotify Web API client supporting:
 * - Automatic 401 token refresh via [SpotifyAuthManager]
 * - Retries with 429 Retry-After, 503 (5s), 5xx (10s), and transient network failures
 * - 2025/2026 endpoint compatibility (POST /me/playlists, /items with /tracks fallback,
 *   artist top-tracks fallback to albums/tracks or search)
 * - Strict write safety enforced via [ManagedPlaylistGuard]
 */
class SpotifyApiClient(
    private val authManager: SpotifyAuthManager,
    private val clientIdProvider: suspend () -> String,
    private val baseUrl: String = "https://api.spotify.com/v1",
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(25, TimeUnit.SECONDS)
        .readTimeout(45, TimeUnit.SECONDS)
        .writeTimeout(45, TimeUnit.SECONDS)
        .build()
) : SpotifyGateway {

    private val json = Json { ignoreUnknownKeys = true }
    private val counter = AtomicInteger(0)
    private var cachedUserId: String? = null

    override val apiCallCount: Int
        get() = counter.get()

    override fun resetApiCallCount() {
        counter.set(0)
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

    override suspend fun getAllUserPlaylists(): List<PlaylistSummaryOption> {
        val results = mutableListOf<PlaylistSummaryOption>()
        var nextUrl: String? = "$baseUrl/me/playlists?limit=50"
        while (nextUrl != null) {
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
                results += PlaylistSummaryOption(id = id, name = name, trackCount = count, ownerId = ownerId)
            }
            nextUrl = obj.str("next")
        }
        return results
    }

    override suspend fun findPlaylistIdByName(name: String): String? {
        return findPlaylistByName(name)?.id
    }

    private suspend fun findPlaylistByName(name: String): FoundPlaylist? {
        var nextUrl: String? = "$baseUrl/me/playlists?limit=50"
        while (nextUrl != null) {
            val obj = executeJson("GET", nextUrl)
            val items = obj.arr("items") ?: break
            for (el in items) {
                val item = el as? JsonObject ?: continue
                val pName = item.str("name") ?: continue
                if (pName == name) {
                    val id = item.str("id") ?: continue
                    val ownerId = item.obj("owner")?.str("id").orEmpty()
                    val desc = item.str("description").orEmpty()
                    return FoundPlaylist(id = id, name = pName, ownerId = ownerId, description = desc)
                }
            }
            nextUrl = obj.str("next")
        }
        return null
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
                executeJson("POST", "$baseUrl/users/${encode(userId)}/playlists", bodyJson)
            } else throw e
        }

        val id = created.str("id")
            ?: throw SpotifyApiException(500, "Created playlist '$name' missing id")
        val actualName = created.str("name") ?: name
        val ownerId = created.obj("owner")?.str("id") ?: userId
        guard.register(role, id, actualName, ownerId)
        return id
    }

    override suspend fun getPlaylistTracks(playlistId: String): List<String> {
        val trackIds = mutableListOf<String>()
        val encodedId = encode(playlistId)
        var nextUrl: String? =
            "$baseUrl/playlists/$encodedId/items?limit=100&additional_types=track"
        var triedLegacy = false

        while (nextUrl != null) {
            val obj = try {
                executeJson("GET", nextUrl)
            } catch (e: SpotifyApiException) {
                if (!triedLegacy && (e.statusCode == 404 || e.statusCode == 400 || e.statusCode == 405)) {
                    triedLegacy = true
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
                }
            }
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
                val id = (el as? JsonObject)?.str("id") ?: continue
                ids += id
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
        val batchSize = 50
        var processed = 0

        for (i in valid.indices step batchSize) {
            val batch = valid.subList(i, minOf(i + batchSize, valid.size))
            try {
                val joined = batch.joinToString(",") { encode(it) }
                val obj = executeJson("GET", "$baseUrl/tracks?ids=$joined")
                val tracks = obj.arr("tracks") ?: JsonArray(emptyList())
                for (el in tracks) {
                    val t = el as? JsonObject ?: continue
                    val parsed = parseTrackMetadata(t) ?: continue
                    info[parsed.id] = parsed
                }
            } catch (e: SpotifyApiException) {
                // Fallback for restricted batch endpoint: fetch individually up to reasonable cap
                if (e.statusCode == 403 || e.statusCode == 404) {
                    for (tid in batch) {
                        runCatching {
                            val t = executeJson("GET", "$baseUrl/tracks/${encode(tid)}")
                            parseTrackMetadata(t)?.let { info[it.id] = it }
                        }
                    }
                }
            } catch (_: Exception) {
                // Continue with remaining batches like PlaylistRX.py
            }
            processed += batch.size
            onProgress(processed, valid.size)
        }
        return info
    }

    override suspend fun getArtistTopTracks(
        artistId: String,
        artistName: String,
        market: String
    ): List<TrackMetadata> {
        // 1. Primary endpoint (same as PlaylistRX.py)
        try {
            val obj = executeJson(
                "GET",
                "$baseUrl/artists/${encode(artistId)}/top-tracks?market=${encode(market.ifBlank { "US" })}"
            )
            val tracks = obj.arr("tracks")?.mapNotNull { (it as? JsonObject)?.let(::parseTrackMetadata) }
            if (!tracks.isNullOrEmpty()) return tracks
        } catch (e: SpotifyApiException) {
            if (e.statusCode != 403 && e.statusCode != 404 && e.statusCode != 410) throw e
        }

        // 2. Fallback for 2025/2026 Personal-tier apps where /top-tracks is restricted:
        // pull artist's recent albums/singles and grab tracks from them
        try {
            val albumsObj = executeJson(
                "GET",
                "$baseUrl/artists/${encode(artistId)}/albums?include_groups=album,single&limit=5&market=${encode(market.ifBlank { "US" })}"
            )
            val albumItems = albumsObj.arr("items") ?: JsonArray(emptyList())
            val collected = linkedMapOf<String, TrackMetadata>()
            for (alEl in albumItems.take(3)) {
                val al = alEl as? JsonObject ?: continue
                val albumId = al.str("id") ?: continue
                val albumName = al.str("name")
                val albumArt = al.arr("images")?.firstOrNull()?.jsonObject?.str("url")
                val tracksObj = runCatching {
                    executeJson("GET", "$baseUrl/albums/${encode(albumId)}/tracks?limit=10")
                }.getOrNull() ?: continue
                val tItems = tracksObj.arr("items") ?: continue
                for (tEl in tItems) {
                    val t = tEl as? JsonObject ?: continue
                    val id = t.str("id") ?: continue
                    val name = t.str("name") ?: continue
                    val firstArtist = t.arr("artists")?.firstOrNull()?.jsonObject
                    collected.putIfAbsent(
                        id,
                        TrackMetadata(
                            id = id,
                            name = name,
                            artistName = firstArtist?.str("name") ?: artistName,
                            artistId = firstArtist?.str("id") ?: artistId,
                            albumName = albumName,
                            albumArtUrl = albumArt,
                            durationMs = t.long("duration_ms") ?: 0L
                        )
                    )
                }
            }
            if (collected.isNotEmpty()) return collected.values.toList()
        } catch (_: Exception) {
            // Fall through to search fallback
        }

        // 3. Final fallback: search by artist name
        val query = encode("artist:\"$artistName\"")
        val searchObj = runCatching {
            executeJson("GET", "$baseUrl/search?q=$query&type=track&limit=10")
        }.getOrNull() ?: return emptyList()
        return searchObj.obj("tracks")?.arr("items")
            ?.mapNotNull { (it as? JsonObject)?.let(::parseTrackMetadata) }
            .orEmpty()
    }

    override suspend fun clearManagedPlaylist(playlistId: String, guard: ManagedPlaylistGuard) {
        // Strict invariant: throws SecurityException for non-managed playlists or Too Much
        guard.requireTrackWriteAllowed(playlistId)
        val encodedId = encode(playlistId)
        val body = """{"uris":[]}"""
        try {
            executeJson("PUT", "$baseUrl/playlists/$encodedId/items", body)
        } catch (e: SpotifyApiException) {
            if (e.statusCode == 404 || e.statusCode == 405) {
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

        var useLegacy = false
        for (i in uris.indices step 100) {
            val batch = uris.subList(i, minOf(i + 100, uris.size))
            val body = buildJsonObject {
                put("uris", buildJsonArray { batch.forEach { add(JsonPrimitive(it)) } })
            }.toString()

            val path = if (useLegacy) "tracks" else "items"
            try {
                executeJson("POST", "$baseUrl/playlists/$encodedId/$path", body)
            } catch (e: SpotifyApiException) {
                if (!useLegacy && (e.statusCode == 404 || e.statusCode == 405)) {
                    useLegacy = true
                    executeJson("POST", "$baseUrl/playlists/$encodedId/tracks", body)
                } else throw e
            }
        }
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
        val maxRetries = 5
        var attempt = 0
        var forceRefresh = false

        while (attempt < maxRetries) {
            attempt++
            val clientId = clientIdProvider()
            val token = authManager.getValidAccessToken(clientId, forceRefresh = forceRefresh)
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
                            forceRefresh = true
                            continue
                        }
                        throw SpotifyApiException(401, "Authentication expired. Please reconnect Spotify.")
                    }
                    429 -> {
                        val retryAfterSec = retryAfterHeader ?: 2L
                        if (attempt < maxRetries) {
                            delay((retryAfterSec.coerceIn(1L, 60L)) * 1000L)
                            continue
                        }
                        throw SpotifyApiException(429, "Rate limited by Spotify API")
                    }
                    503 -> {
                        if (attempt < maxRetries) {
                            delay(5_000L)
                            continue
                        }
                        throw SpotifyApiException(503, "Spotify service unavailable")
                    }
                    in 500..599 -> {
                        if (attempt < maxRetries) {
                            delay(10_000L)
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
                delay(1500L * attempt)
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
}
