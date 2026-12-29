package com.playlistrx.app

import com.playlistrx.app.updater.AppReleaseArtifact
import com.playlistrx.app.updater.UpdateRepositoryClient
import com.playlistrx.app.updater.UpdateVersionComparator
import kotlinx.coroutines.test.runTest
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.security.MessageDigest

class UpdateManagerTest {

    private fun sampleArtifact(code: Int, name: String) = AppReleaseArtifact(
        versionCode = code,
        versionName = name,
        file = "PlaylistRX.apk",
        downloadUrl = "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/dev/Releases/PlaylistRX.apk",
        sha256 = "abc123",
        sizeBytes = 100L,
        notes = "Test release"
    )

    @Test
    fun comparatorHandlesUpgradesCurrentAndDowngrades() {
        assertTrue(UpdateVersionComparator.compareSemVer("1.10.0", "1.2.0") > 0)
        assertTrue(UpdateVersionComparator.compareSemVer("v2.0", "1.9.9") > 0)
        assertEquals(0, UpdateVersionComparator.compareSemVer("1.1.0", "1.1"))

        assertTrue(UpdateVersionComparator.isUpdateAvailable(1L, "1.0.0", sampleArtifact(2, "1.1.0")))
        assertFalse(UpdateVersionComparator.isDowngrade(1L, "1.0.0", sampleArtifact(2, "1.1.0")))

        assertFalse(UpdateVersionComparator.isUpdateAvailable(2L, "1.1.0", sampleArtifact(2, "1.1.0")))
        assertFalse(UpdateVersionComparator.isDowngrade(2L, "1.1.0", sampleArtifact(2, "1.1.0")))

        assertTrue(UpdateVersionComparator.isUpdateAvailable(2L, "1.1.0", sampleArtifact(1, "1.0.0")))
        assertTrue(UpdateVersionComparator.isDowngrade(2L, "1.1.0", sampleArtifact(1, "1.0.0")))
    }

    @Test
    fun buildsExpectedManifestUrlsAndResolvesBranch() {
        assertEquals(
            "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/main/Releases/manifest.json",
            UpdateRepositoryClient.manifestUrl("main")
        )
        assertEquals(
            "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/dev/Releases/manifest.json",
            UpdateRepositoryClient.manifestUrl("dev")
        )
        assertEquals(
            "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/dev/Releases/PlaylistRX.apk",
            UpdateRepositoryClient.resolveBranchUrl(
                "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/main/Releases/PlaylistRX.apk",
                "dev"
            )
        )
    }

    @Test
    fun fetchManifestAppendsCacheBusterAndParsesRxDevSchema() = runTest {
        val server = MockWebServer()
        server.enqueue(
            MockResponse().setBody(
                """
                {
                  "schemaVersion": 1,
                  "repo": "gcfrxbots/PlaylistRX",
                  "branch": "dev",
                  "updatedAtUtc": "2026-12-29T18:00:00Z",
                  "app": {
                    "versionCode": 2,
                    "versionName": "1.1.0",
                    "file": "PlaylistRX.apk",
                    "downloadUrl": "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/dev/Releases/PlaylistRX.apk",
                    "sha256": "deadbeef",
                    "sizeBytes": 12345,
                    "notes": "Updated updater"
                  }
                }
                """.trimIndent()
            )
        )
        server.start()
        try {
            val client = UpdateRepositoryClient()
            val result = client.fetchManifest(server.url("/Releases/manifest.json").toString())
            assertTrue(result.isSuccess)
            val manifest = result.getOrThrow()
            assertEquals("gcfrxbots/PlaylistRX", manifest.repo)
            assertEquals(2, manifest.app?.versionCode)
            assertEquals("1.1.0", manifest.app?.versionName)

            val recorded = server.takeRequest()
            assertTrue(recorded.path!!.contains("_t="))
        } finally {
            server.shutdown()
        }
    }

    @Test
    fun downloadVerifiedFileChecksSha256Strictly() = runTest {
        val payload = "playlistrx-apk-bytes".toByteArray()
        val expectedHash = MessageDigest.getInstance("SHA-256")
            .digest(payload)
            .joinToString("") { "%02x".format(it) }

        val server = MockWebServer()
        server.enqueue(MockResponse().setBody(okio.Buffer().write(payload)))
        server.enqueue(MockResponse().setBody(okio.Buffer().write(payload)))
        server.start()

        val dest = File.createTempFile("rx_dl_test", ".apk")
        try {
            val client = UpdateRepositoryClient()
            val ok = client.downloadVerifiedFile(
                downloadUrl = server.url("/Releases/PlaylistRX.apk").toString(),
                expectedSha256 = expectedHash,
                destinationFile = dest,
                expectedSizeBytes = payload.size.toLong()
            )
            assertTrue(ok.isSuccess)
            assertEquals(expectedHash, UpdateRepositoryClient.computeSha256Hex(dest))

            val bad = client.downloadVerifiedFile(
                downloadUrl = server.url("/Releases/PlaylistRX.apk").toString(),
                expectedSha256 = "0000000000000000000000000000000000000000000000000000000000000000",
                destinationFile = dest,
                expectedSizeBytes = payload.size.toLong()
            )
            assertTrue(bad.isFailure)
        } finally {
            dest.delete()
            server.shutdown()
        }
    }
}
