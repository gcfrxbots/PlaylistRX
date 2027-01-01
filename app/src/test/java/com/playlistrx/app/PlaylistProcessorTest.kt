package com.playlistrx.app

import com.playlistrx.app.data.spotify.ManagedPlaylistGuard
import com.playlistrx.app.data.spotify.SpotifyApiException
import com.playlistrx.app.data.spotify.SpotifyGateway
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.CustomPlaylistConfig
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistOverrideConfig
import com.playlistrx.app.domain.TrackFilterConfig
import com.playlistrx.app.domain.PlaylistProcessor
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.RejectionCategory
import com.playlistrx.app.domain.SpotifyUserProfile
import com.playlistrx.app.domain.TrackMetadata
import com.playlistrx.app.worker.RefillWorker
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.time.LocalDateTime
import kotlin.random.Random

class PlaylistProcessorTest {

    private class FakeSpotifyGateway : SpotifyGateway {
        override var apiCallCount: Int = 0
        override fun resetApiCallCount() { apiCallCount = 0 }

        val trackWrites = mutableListOf<Pair<String, String>>() // (action, playlistId)
        val coverWrites = mutableListOf<String>()
        val updatedDescriptions = mutableMapOf<String, String>()
        val requestedDescriptions = mutableMapOf<ManagedPlaylistRole, String>()
        val playlists = mutableMapOf<String, MutableList<String>>(
            "pl_chill" to mutableListOf("s1", "s2", "s3", "s4", "s5", "s_dup", "s_bl"),
            "pl_dw" to mutableListOf("dw1"),
            "pl_master" to mutableListOf("s1"),
            "pl_radio" to mutableListOf(),
            "pl_toomuch" to mutableListOf("bl1", "bl2", "bl3")
        )
        val playlistNames = mutableMapOf(
            "Chill" to "pl_chill",
            "Discover Weekly" to "pl_dw",
            "[RX] Master" to "pl_master",
            "[RX] Radio" to "pl_radio",
            "[RX] Songs I Hear Too Much" to "pl_toomuch"
        )
        val trackCatalog = mapOf(
            "s1" to TrackMetadata("s1", "Alpha", "GoodArtist", "a_good"),
            "s2" to TrackMetadata("s2", "Beta", "GoodArtist", "a_good"),
            "s3" to TrackMetadata("s3", "Gamma", "IndieBand", "a_indie"),
            "s4" to TrackMetadata("s4", "Delta", "IndieBand", "a_indie"),
            "s5" to TrackMetadata("s5", "Epsilon", "FreshAct", "a_fresh"),
            "s_dup" to TrackMetadata("s_dup", "Alpha", "GoodArtist", "a_good"), // duplicate name+artist
            "s_bl" to TrackMetadata("s_bl", "Sick Song", "TiredArtist", "a_tired"),
            "bl1" to TrackMetadata("bl1", "T1", "TiredArtist", "a_tired"),
            "bl2" to TrackMetadata("bl2", "T2", "TiredArtist", "a_tired"),
            "bl3" to TrackMetadata("bl3", "T3", "TiredArtist", "a_tired"),
            "dw1" to TrackMetadata("dw1", "Discovery", "NewAct", "a_new"),
            "r1" to TrackMetadata("r1", "Radio Track 1", "GoodArtist", "a_good"),
            "r_live" to TrackMetadata("r_live", "Radio Track (Live)", "GoodArtist", "a_good"),
            "hop1" to TrackMetadata("hop1", "Master of Riff", "Metallica", "a_met")
        )

        override suspend fun getCurrentUser() = SpotifyUserProfile("u1", "Grant")
        override suspend fun getAllUserPlaylists() = listOf(
            PlaylistSummaryOption(id = "pl_chill", name = "Chill", trackCount = 7, ownerId = "u1"),
            PlaylistSummaryOption(id = "pl_dw", name = "Discover Weekly", trackCount = 1, ownerId = "spotify"),
            PlaylistSummaryOption(id = "pl_master", name = "[RX] Master", trackCount = 1, ownerId = "u1"),
            PlaylistSummaryOption(id = "pl_radio", name = "[RX] Radio", trackCount = 0, ownerId = "u1"),
            PlaylistSummaryOption(id = "pl_toomuch", name = "[RX] Songs I Hear Too Much", trackCount = 3, ownerId = "u1")
        )
        override suspend fun findPlaylistIdByName(name: String): String? = playlistNames[name]

        override suspend fun getOrCreateManagedPlaylist(
            role: ManagedPlaylistRole,
            name: String,
            description: String,
            guard: ManagedPlaylistGuard
        ): String {
            val id = playlistNames[name]!!
            guard.register(role, id, name, "u1")
            requestedDescriptions[role] = description
            return id
        }

        override suspend fun getOrCreateCustomManagedPlaylist(
            customId: String,
            name: String,
            description: String,
            guard: ManagedPlaylistGuard
        ): String {
            val id = playlistNames.getOrPut(name) { "pl_custom_$customId" }
            playlists.putIfAbsent(id, mutableListOf())
            guard.registerCustom(customId, id, name, "u1")
            return id
        }

        override suspend fun getSimilarArtists(artistId: String, artistName: String): List<Pair<String?, String>> {
            return listOf("a_met" to "Metallica")
        }

        override suspend fun getPlaylistTracks(playlistId: String): List<String> {
            apiCallCount++
            return playlists[playlistId].orEmpty().toList()
        }

        override suspend fun getLikedTracks(onBatch: (Int) -> Unit): List<String> = emptyList()
        override suspend fun getUserTopTracks(maxTracks: Int, timeRange: String): List<String> = emptyList()

        override suspend fun getTracksInfo(trackIds: List<String>, onProgress: (Int, Int) -> Unit): Map<String, TrackMetadata> {
            apiCallCount++
            return trackIds.mapNotNull { id -> trackCatalog[id]?.let { id to it } }.toMap()
        }

        override suspend fun getArtistTopTracks(artistId: String, artistName: String, market: String): List<TrackMetadata> {
            apiCallCount++
            return when {
                artistId == "a_met" || artistName.equals("Metallica", ignoreCase = true) -> listOf(trackCatalog["hop1"]!!)
                artistId == "a_good" -> listOf(trackCatalog["r1"]!!, trackCatalog["r_live"]!!)
                else -> emptyList()
            }
        }

        override suspend fun clearManagedPlaylist(playlistId: String, guard: ManagedPlaylistGuard) {
            guard.requireTrackWriteAllowed(playlistId)
            trackWrites += "CLEAR" to playlistId
            playlists[playlistId]?.clear()
            apiCallCount++
        }

        override suspend fun addTracksToManagedPlaylist(playlistId: String, trackIds: List<String>, guard: ManagedPlaylistGuard) {
            guard.requireTrackWriteAllowed(playlistId)
            trackWrites += "ADD" to playlistId
            playlists[playlistId]?.addAll(trackIds)
            apiCallCount++
        }

        override suspend fun updateManagedPlaylistDescription(
            playlistId: String,
            description: String,
            guard: ManagedPlaylistGuard
        ) {
            guard.requireTrackWriteAllowed(playlistId)
            updatedDescriptions[playlistId] = description
            apiCallCount++
        }

        override suspend fun uploadManagedPlaylistCover(playlistId: String, jpegBytes: ByteArray, guard: ManagedPlaylistGuard) {
            guard.requireCoverWriteAllowed(playlistId)
            coverWrites += playlistId
            apiCallCount++
        }
    }

    @Test
    fun fullRunNeverModifiesSourceOrTooMuchPlaylistsAndFiltersProperly() = runTest {
        val fake = FakeSpotifyGateway()
        val processor = PlaylistProcessor(
            gateway = fake,
            coverProvider = { byteArrayOf(1, 2, 3) },
            random = Random(42)
        )

        val settings = AppSettings(
            global = AppSettings().global.copy(
                playlistsToInclude = listOf("Chill"),
                excludedWords = listOf("Live"),
                assignPlaylistCovers = true,
                weighting = AppSettings().global.weighting.copy(artistBlacklistMinSongs = 3)
            ),
            master = AppSettings().master.copy(
                masterSongsLimit = 3,
                includeRadioInMaster = true
            ),
            radio = AppSettings().radio.copy(
                numberOfRadioArtists = 5,
                radioArtistSongs = 5,
                removeRadioSongsByWeight = false
            )
        )

        val result = processor.runFullPrescription(settings, trigger = "Test")

        // Verify logs carry real wall-clock timestamps like [12/30 11:55:11 AM]
        val stampRegex = Regex("""^\[\d{2}/\d{2} \d{1,2}:\d{2}:\d{2} [AP]M\] """)
        assertTrue("Expected timestamped log line, got: ${result.logs.firstOrNull()}", result.logs.all { stampRegex.containsMatchIn(it) })

        // Verify strict safety invariant: track writes ONLY hit Master & Radio
        val writtenPlaylistIds = fake.trackWrites.map { it.second }.toSet()
        assertEquals(setOf("pl_master", "pl_radio"), writtenPlaylistIds)
        assertFalse(writtenPlaylistIds.contains("pl_chill"))
        assertFalse(writtenPlaylistIds.contains("pl_dw"))
        assertFalse(writtenPlaylistIds.contains("pl_toomuch"))

        // Verify covers uploaded to all 3 [RX] playlists and NOTHING else
        assertEquals(setOf("pl_master", "pl_radio", "pl_toomuch"), fake.coverWrites.toSet())

        // Verify blacklisted artist was excluded from Master
        val masterTracks = fake.playlists["pl_master"]!!
        assertFalse(masterTracks.contains("s_bl"))

        // Verify Radio excluded "Live" track and picked artist track r1 (Discover Weekly integration removed)
        val radioTracks = fake.playlists["pl_radio"]!!
        assertTrue(radioTracks.contains("r1"))
        assertFalse(radioTracks.contains("r_live"))
        assertFalse(radioTracks.contains("dw1"))

        // Verify Master truncated to 3 BEFORE mixing Radio (1 track: r1) => total 4
        assertEquals(4, masterTracks.size)
        assertTrue(result.record.success)

        // Verify Spotify playlist descriptions match exact requested text
        assertEquals(
            ManagedPlaylistRole.MASTER.playlistDescription,
            fake.requestedDescriptions[ManagedPlaylistRole.MASTER]
        )
        assertEquals(
            ManagedPlaylistRole.RADIO.playlistDescription,
            fake.requestedDescriptions[ManagedPlaylistRole.RADIO]
        )
        assertEquals(
            ManagedPlaylistRole.TOO_MUCH.playlistDescription,
            fake.requestedDescriptions[ManagedPlaylistRole.TOO_MUCH]
        )

        // Verify Master & Radio Spotify descriptions stamped with Last updated by PlaylistRX, and TOO_MUCH untouched
        assertTrue(
            fake.updatedDescriptions["pl_master"]!!.startsWith(ManagedPlaylistRole.MASTER.playlistDescription) &&
                fake.updatedDescriptions["pl_master"]!!.contains("Last updated by PlaylistRX:")
        )
        assertTrue(
            fake.updatedDescriptions["pl_radio"]!!.startsWith(ManagedPlaylistRole.RADIO.playlistDescription) &&
                fake.updatedDescriptions["pl_radio"]!!.contains("Last updated by PlaylistRX:")
        )
        assertFalse(fake.updatedDescriptions.containsKey("pl_toomuch"))

        // Verify deduplication still occurred (Alpha appears at most once) and duplicates are NOT listed as rejections
        assertTrue(masterTracks.count { it == "s1" || it == "s_dup" } <= 1)

        // Verify unplaylisted Radio discovery (r1) starts at 9 while personal playlist tracks start at 10
        val radioEntries = result.snapshots[ManagedPlaylistRole.RADIO.name]!!.tracks
        val r1Entry = radioEntries.first { it.track.id == "r1" }
        assertTrue(r1Entry.evaluation.notInUserPlaylist)
        assertEquals(9f, r1Entry.evaluation.baseWeight, 0.01f)

        val masterEntries = result.snapshots[ManagedPlaylistRole.MASTER.name]!!.tracks
        val personalEntry = masterEntries.firstOrNull { it.track.id in setOf("s1", "s2", "s3", "s4", "s5", "s_dup") }
        assertTrue(personalEntry != null)
        assertFalse(personalEntry!!.evaluation.notInUserPlaylist)
        assertEquals(10f, personalEntry.evaluation.baseWeight, 0.01f)

        // Verify rejected songs and reasons were captured for searchability
        val masterRejected = result.snapshots[ManagedPlaylistRole.MASTER.name]!!.rejectedTracks
        val radioRejected = result.snapshots[ManagedPlaylistRole.RADIO.name]!!.rejectedTracks
        assertTrue(masterRejected.any { it.category == RejectionCategory.BLACKLISTED_ARTIST && it.track.id == "s_bl" })
        assertFalse(masterRejected.any { it.category == RejectionCategory.DEDUPLICATED })
        assertTrue(masterRejected.any { it.category == RejectionCategory.MASTER_CAP_TRUNCATED })
        assertTrue(radioRejected.any { it.category == RejectionCategory.EXCLUDED_WORD && it.track.id == "r_live" })

        // Verify scheduled-run completion notification report contains rich run metrics
        val (summary, report) = RefillWorker.buildSuccessReport(result)
        assertTrue(summary.contains("Master"))
        assertTrue(summary.contains("Radio"))
        assertTrue(summary.contains("API calls"))
        assertTrue(report.contains("Master:"))
        assertTrue(report.contains("Radio:"))
        assertTrue(report.contains("Too Much:"))
    }

    @Test
    fun consecutive429sTriggerRadioCircuitBreakerWithoutHanging() = runTest {
        val baseFake = FakeSpotifyGateway()
        // Seed Master with 4 distinct artists so the 3-consecutive-429 breaker trips before the 4th
        baseFake.playlists["pl_master"] = mutableListOf("s1", "s3", "s5", "dw1")
        val rateLimitedArtists = mutableListOf<String>()
        val gateway = object : SpotifyGateway by baseFake {
            override suspend fun getArtistTopTracks(artistId: String, artistName: String, market: String): List<TrackMetadata> {
                rateLimitedArtists += artistId
                throw SpotifyApiException(429, "Rate limited")
            }
        }
        val processor = PlaylistProcessor(gateway = gateway, random = Random(1))
        val settings = AppSettings(
            global = AppSettings().global.copy(playlistsToInclude = listOf("Chill")),
            master = AppSettings().master.copy(masterSongsLimit = 10, includeRadioInMaster = true),
            radio = AppSettings().radio.copy(numberOfRadioArtists = 10)
        )

        val result = processor.runFullPrescription(settings, trigger = "Scheduled")
        assertTrue(result.record.success)
        assertEquals(3, rateLimitedArtists.size)
        assertTrue(result.record.warnings.any { it.contains("early") || it.contains("429") })
        assertTrue(result.logs.any { it.contains("Stopping Radio artist lookups early") })
        // Even though Radio artists were rate limited, Master still completed cleanly
        assertTrue(baseFake.playlists["pl_master"]!!.isNotEmpty())
    }

    @Test
    fun spotifyDescriptionAppendsTimestampForMasterAndRadio() {
        val ts = LocalDateTime.of(2026, 12, 31, 3, 2)
        assertEquals(
            "${ManagedPlaylistRole.MASTER.playlistDescription}. Last updated by PlaylistRX: 3:02 AM, 12.31.26",
            PlaylistProcessor.buildSpotifyDescription(ManagedPlaylistRole.MASTER, ts)
        )
        assertEquals(
            "${ManagedPlaylistRole.RADIO.playlistDescription}. Last updated by PlaylistRX: 3:02 AM, 12.31.26",
            PlaylistProcessor.buildSpotifyDescription(ManagedPlaylistRole.RADIO, ts)
        )
    }

    @Test
    fun radioSongsToMixIntoMasterCapsMixedRadioTracks() = runTest {
        val fake = FakeSpotifyGateway()
        val processor = PlaylistProcessor(
            gateway = fake,
            coverProvider = { byteArrayOf(1, 2, 3) },
            random = Random(7)
        )
        val settings = AppSettings(
            global = AppSettings().global.copy(
                playlistsToInclude = listOf("Chill"),
                excludedWords = listOf("Live"),
                assignPlaylistCovers = false
            ),
            master = AppSettings().master.copy(
                masterSongsLimit = 10,
                includeRadioInMaster = true,
                radioSongsToMixIntoMaster = 0
            ),
            radio = AppSettings().radio.copy(
                numberOfRadioArtists = 5,
                radioArtistSongs = 5,
                removeRadioSongsByWeight = false
            )
        )

        val result = processor.runFullPrescription(settings, trigger = "Test")
        assertTrue(result.record.success)
        assertTrue("Expected r1 in Radio", fake.playlists["pl_radio"]!!.contains("r1"))
        assertFalse("Expected r1 NOT mixed into Master when mix cap is 0", fake.playlists["pl_master"]!!.contains("r1"))
    }

    @Test
    fun similarArtistHopsAndCustomPlaylistWorkEndToEnd() = runTest {
        val fake = FakeSpotifyGateway()
        val capturedCustomCoverCalls = mutableListOf<Pair<String, String>>()
        val processor = PlaylistProcessor(
            gateway = fake,
            coverProvider = { byteArrayOf(1, 2, 3) },
            customCoverProvider = { coverId, name ->
                capturedCustomCoverCalls += coverId to name
                byteArrayOf(4, 5, 6)
            },
            random = Random(11)
        )
        val custom = CustomPlaylistConfig(
            id = "c_metal",
            name = "[RX] Heavy Mix",
            coverId = "custom_12",
            songsLimit = 50,
            newMusicEnabled = true,
            newMusicArtistCount = 5,
            newMusicSongsPerArtist = 3,
            newMusicApplyWeight = false,
            similarArtistHopsEnabled = true,
            similarArtistHopsPercent = 100
        )
        val settings = AppSettings(
            global = AppSettings().global.copy(
                playlistsToInclude = listOf("Chill"),
                assignPlaylistCovers = true
            ),
            master = AppSettings().master.copy(masterSongsLimit = 10),
            radio = AppSettings().radio.copy(
                numberOfRadioArtists = 5,
                radioArtistSongs = 3,
                removeRadioSongsByWeight = false,
                similarArtistHopsEnabled = true,
                similarArtistHopsPercent = 100
            ),
            customPlaylists = listOf(custom)
        )

        val result = processor.runFullPrescription(settings, trigger = "Test")
        assertTrue(result.record.success)
        assertTrue("Expected hopped Metallica track in Radio", fake.playlists["pl_radio"]!!.contains("hop1"))
        assertTrue("Expected custom playlist created & populated", fake.playlists["pl_custom_c_metal"]!!.contains("hop1"))
        assertTrue("Expected custom cover uploaded", fake.coverWrites.contains("pl_custom_c_metal"))
        assertEquals(listOf("custom_12" to "[RX] Heavy Mix"), capturedCustomCoverCalls)
        assertTrue("Expected custom snapshot saved", result.snapshots.containsKey("CUSTOM_c_metal"))
        assertEquals(fake.playlists["pl_custom_c_metal"]!!.size, result.record.customPlaylistCounts["c_metal"])
    }

    @Test
    fun masterMaxIntensityFiltersOutHeavyRadioMixTracksEvenWhenApisReturnNothing() = runTest {
        val fake = FakeSpotifyGateway()
        // Add an unenriched heavy metal track to Radio artist catalog & a chill track to source playlist
        val ffdpTrack = TrackMetadata("ffdp_hts", "Hard To See", "Five Finger Death Punch", "a_ffdp")
        val chillTrack = TrackMetadata("bi_hol", "Holocene", "Bon Iver", "a_bon")
        val gateway = object : SpotifyGateway by fake {
            override suspend fun getPlaylistTracks(playlistId: String): List<String> {
                return if (playlistId == "pl_chill") listOf("bi_hol", "ffdp_hts") else fake.getPlaylistTracks(playlistId)
            }
            override suspend fun getTracksInfo(trackIds: List<String>, onProgress: (Int, Int) -> Unit): Map<String, TrackMetadata> {
                val extra = mapOf("ffdp_hts" to ffdpTrack, "bi_hol" to chillTrack)
                return fake.getTracksInfo(trackIds, onProgress) + trackIds.mapNotNull { id -> extra[id]?.let { id to it } }.toMap()
            }
            override suspend fun getArtistTopTracks(artistId: String, artistName: String, market: String): List<TrackMetadata> {
                return if (artistId == "a_ffdp" || artistName.contains("Five Finger", true)) listOf(ffdpTrack)
                else listOf(ffdpTrack)
            }
        }

        val processor = PlaylistProcessor(gateway = gateway, random = Random(3))
        val settings = AppSettings(
            global = AppSettings().global.copy(
                playlistsToInclude = listOf("Chill"),
                assignPlaylistCovers = false
            ),
            master = AppSettings().master.copy(
                masterSongsLimit = 50,
                includeRadioInMaster = true,
                overrides = PlaylistOverrideConfig(
                    filtersOverride = TrackFilterConfig(
                        intensityFilterEnabled = true,
                        minIntensity = 0,
                        maxIntensity = 30,
                        intensityOutsidePenalty = 10f
                    )
                )
            ),
            radio = AppSettings().radio.copy(
                numberOfRadioArtists = 5,
                radioArtistSongs = 3,
                removeRadioSongsByWeight = false
            )
        )

        val result = processor.runFullPrescription(settings, trigger = "Test")
        assertTrue(result.record.success)
        // Radio itself has no intensity filter so it has ffdp_hts, whereas Master (max 30% intensity) blocks it from both source AND Radio mix!
        assertTrue("Expected Radio to contain ffdp_hts", fake.playlists["pl_radio"]!!.contains("ffdp_hts"))
        assertFalse("Expected Master (maxIntensity=30) to block ffdp_hts", fake.playlists["pl_master"]!!.contains("ffdp_hts"))
        assertTrue("Expected Master (maxIntensity=30) to keep Bon Iver Holocene", fake.playlists["pl_master"]!!.contains("bi_hol"))
    }
}
