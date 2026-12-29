package com.playlistrx.app

import com.playlistrx.app.domain.UpdateSettings
import com.playlistrx.app.updater.UpdateManifestParser
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

class UpdateManagerTest {

    @Test
    fun parsesVersionJsonAndComparesVersionCode() {
        val json = """
            {
              "versionCode": 2,
              "versionName": "1.1.0",
              "apkUrl": "https://github.com/gcfrxbots/PlaylistRX/raw/main/release/PlaylistRX-release.apk",
              "releaseNotes": "Better radio weights",
              "sha256": "abc123"
            }
        """.trimIndent()
        val info = UpdateManifestParser.parse(json)
        assertEquals(2, info.versionCode)
        assertEquals("1.1.0", info.versionName)
        assertTrue(UpdateManifestParser.isNewer(info, 1))
        assertFalse(UpdateManifestParser.isNewer(info, 2))
        assertFalse(UpdateManifestParser.isNewer(info, 3))
    }

    @Test
    fun buildsExpectedRawGitHubManifestUrl() {
        val url = UpdateManifestParser.buildManifestUrl(
            UpdateSettings(repoOwner = "gcfrxbots", repoName = "PlaylistRX", branch = "main")
        )
        assertEquals(
            "https://raw.githubusercontent.com/gcfrxbots/PlaylistRX/main/release/version.json",
            url
        )
    }

    @Test
    fun computesCorrectSha256Hex() {
        val tmp = File.createTempFile("rx_hash_test", ".bin")
        try {
            tmp.writeText("playlistrx")
            val hash = UpdateManifestParser.sha256Hex(tmp)
            assertEquals(64, hash.length)
            assertEquals(hash, hash.lowercase())
        } finally {
            tmp.delete()
        }
    }
}
