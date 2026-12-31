package com.playlistrx.app

import com.playlistrx.app.data.spotify.ManagedPlaylistGuard
import com.playlistrx.app.data.spotify.SpotifyApiClient
import com.playlistrx.app.data.spotify.SpotifyApiException
import com.playlistrx.app.domain.ManagedPlaylistRole
import kotlinx.coroutines.test.runTest
import okhttp3.OkHttpClient
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Before
import org.junit.Test

class SpotifyApiClientTest {

    private lateinit var server: MockWebServer
    private lateinit var client: SpotifyApiClient

    @Before
    fun setUp() {
        server = MockWebServer()
        server.start()
        val baseUrl = server.url("/v1").toString().trimEnd('/')
        client = SpotifyApiClient(
            clientIdProvider = { "client_id" },
            baseUrl = baseUrl,
            httpClient = OkHttpClient(),
            tokenProvider = { _, _ -> "fake_token" }
        )
    }

    @After
    fun tearDown() {
        server.shutdown()
    }

    @Test
    fun playlistDirectoryIsCachedAcrossMultipleLookups() = runTest {
        server.enqueue(
            MockResponse().setBody(
                """
                {
                  "items": [
                    {"id":"p1","name":"Chill","owner":{"id":"u1"},"tracks":{"total":5},"description":""},
                    {"id":"p2","name":"Discover Weekly","owner":{"id":"spotify"},"tracks":{"total":30},"description":""}
                  ],
                  "next": null
                }
                """.trimIndent()
            )
        )

        val all = client.getAllUserPlaylists()
        val id1 = client.findPlaylistIdByName("Chill")
        val id2 = client.findPlaylistIdByName("Discover Weekly")
        val missing = client.findPlaylistIdByName("Nonexistent")

        assertEquals(2, all.size)
        assertEquals("p1", id1)
        assertEquals("p2", id2)
        assertEquals(null, missing)
        assertEquals(1, server.requestCount)
    }

    @Test
    fun getPlaylistTracksHarvestsMetadataSoGetTracksInfoMakesZeroCalls() = runTest {
        server.enqueue(
            MockResponse().setBody(
                """
                {
                  "items": [
                    {
                      "track": {
                        "id": "t1",
                        "type": "track",
                        "name": "Harvested Song",
                        "duration_ms": 200000,
                        "artists": [{"id": "a1", "name": "Test Artist"}],
                        "album": {"name": "Album 1", "images": [{"url": "https://img/cover.jpg"}]}
                      }
                    }
                  ],
                  "next": null
                }
                """.trimIndent()
            )
        )

        val ids = client.getPlaylistTracks("pl_1")
        val info = client.getTracksInfo(ids)

        assertEquals(listOf("t1"), ids)
        assertEquals(1, info.size)
        assertEquals("Harvested Song", info["t1"]?.name)
        assertEquals("Test Artist", info["t1"]?.artistName)
        assertEquals("https://img/cover.jpg", info["t1"]?.albumArtUrl)
        // Only the single /items request should have been made — zero /tracks requests!
        assertEquals(1, server.requestCount)
    }

    @Test
    fun artistTopTracksCaches403AndUsesOneCallSearchFallback() = runTest {
        // Artist 1: /top-tracks returns 403 -> falls back to 1-call /search
        server.enqueue(MockResponse().setResponseCode(403).setBody("""{"error":"forbidden"}"""))
        server.enqueue(
            MockResponse().setBody(
                """
                {
                  "tracks": {
                    "items": [
                      {"id":"st1","name":"Search Hit 1","artists":[{"id":"a1","name":"Band One"}],"album":{"name":"LP"}}
                    ]
                  }
                }
                """.trimIndent()
            )
        )
        // Artist 2: skips /top-tracks entirely and goes straight to /search (1 request!)
        server.enqueue(
            MockResponse().setBody(
                """
                {
                  "tracks": {
                    "items": [
                      {"id":"st2","name":"Search Hit 2","artists":[{"id":"a2","name":"Band Two"}],"album":{"name":"LP"}}
                    ]
                  }
                }
                """.trimIndent()
            )
        )

        val logs = mutableListOf<String>()
        client.setDiagnosticLogger { logs += it }

        val first = client.getArtistTopTracks("a1", "Band One", "US")
        val second = client.getArtistTopTracks("a2", "Band Two", "US")

        assertEquals("st1", first.first().id)
        assertEquals("st2", second.first().id)
        // Total requests: a1 top-tracks (403) + a1 search + a2 search = 3 (no 403 probe for a2!)
        assertEquals(3, server.requestCount)
        assertTrue(logs.any { it.contains("restricted") })
    }

    @Test
    fun replaceManagedPlaylistTracksUsesSinglePutForUpTo100AndPutPlusPostFor150() = runTest {
        val guard = ManagedPlaylistGuard("u1")
        guard.register(ManagedPlaylistRole.MASTER, "pl_m", "[RX] Master", "u1")

        // 50 tracks => 1 PUT
        server.enqueue(MockResponse().setBody("{}"))
        val fifty = (1..50).map { "t$it" }
        client.replaceManagedPlaylistTracks("pl_m", fifty, guard)
        val req1 = server.takeRequest()
        assertEquals("PUT", req1.method)
        assertTrue(req1.path!!.startsWith("/v1/playlists/pl_m/items"))
        assertEquals(1, server.requestCount)

        // 150 tracks => 1 PUT + 1 POST
        server.enqueue(MockResponse().setBody("{}"))
        server.enqueue(MockResponse().setBody("{}"))
        val oneFifty = (1..150).map { "t$it" }
        client.replaceManagedPlaylistTracks("pl_m", oneFifty, guard)
        val req2 = server.takeRequest()
        val req3 = server.takeRequest()
        assertEquals("PUT", req2.method)
        assertEquals("POST", req3.method)
        assertEquals(3, server.requestCount)
    }

    @Test
    fun largeRetryAfter429FastFailsInsteadOfHanging() = runTest {
        server.enqueue(
            MockResponse()
                .setResponseCode(429)
                .addHeader("Retry-After", "120")
                .setBody("""{"error":"rate limited"}""")
        )

        try {
            client.getCurrentUser()
            fail("Expected SpotifyApiException(429)")
        } catch (e: SpotifyApiException) {
            assertEquals(429, e.statusCode)
            assertTrue(e.message.contains("120"))
        }
        assertEquals(1, server.requestCount)
    }
}
