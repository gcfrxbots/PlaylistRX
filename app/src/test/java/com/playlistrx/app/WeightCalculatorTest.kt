package com.playlistrx.app

import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.GenreIntensityEstimator
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistOverrideConfig
import com.playlistrx.app.domain.TrackFilterConfig
import com.playlistrx.app.domain.TrackMetadata
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightingConfig
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class WeightCalculatorTest {

    private fun defaultEffective(modifier: Float = 1f) =
        AppSettings().copy(
            global = AppSettings().global.copy(weightModifier = modifier)
        ).resolveFor(ManagedPlaylistRole.MASTER)

    @Test
    fun freshSongGetsFullWeight() {
        val track = TrackMetadata(id = "t1", name = "Fresh Tune", artistName = "Indie Band")
        val eval = WeightCalculator.evaluate(track, emptyMap(), emptyMap(), emptyMap(), emptySet(), defaultEffective())
        assertFalse(eval.isBlacklisted)
        assertEquals(10f, eval.finalWeight, 0.01f)
        assertEquals(1f, eval.inclusionProbability, 0.01f)
        assertTrue(eval.breakdown.isEmpty())
    }

    @Test
    fun tooMuchOccurrencesScaleProperly() {
        val track = TrackMetadata(id = "t1", name = "Song", artistName = "Artist")
        val eff = defaultEffective(1f)

        assertEquals(5f, WeightCalculator.evaluate(track, emptyMap(), mapOf("t1" to 1), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        assertEquals(3f, WeightCalculator.evaluate(track, emptyMap(), mapOf("t1" to 2), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        assertEquals(1f, WeightCalculator.evaluate(track, emptyMap(), mapOf("t1" to 3), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        assertEquals(1f, WeightCalculator.evaluate(track, emptyMap(), mapOf("t1" to 5), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
    }

    @Test
    fun topTracksTiersMatchPythonLogic() {
        val track = TrackMetadata(id = "t1", name = "Hit", artistName = "Pop")
        val eff = defaultEffective(1f)

        // pos < 50 => -5
        assertEquals(5f, WeightCalculator.evaluate(track, mapOf("t1" to 0), emptyMap(), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        assertEquals(5f, WeightCalculator.evaluate(track, mapOf("t1" to 49), emptyMap(), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        // pos 50..99 => -4
        assertEquals(6f, WeightCalculator.evaluate(track, mapOf("t1" to 50), emptyMap(), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        // pos 100..199 => -3
        assertEquals(7f, WeightCalculator.evaluate(track, mapOf("t1" to 199), emptyMap(), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        // pos >= 200 => 0 penalty
        assertEquals(10f, WeightCalculator.evaluate(track, mapOf("t1" to 200), emptyMap(), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
    }

    @Test
    fun artistFatigueAndAutoBlacklistWork() {
        val track = TrackMetadata(id = "t1", name = "Track", artistName = "Overplayed Artist")
        val eff = defaultEffective(1f)

        assertEquals(8f, WeightCalculator.evaluate(track, emptyMap(), emptyMap(), mapOf("Overplayed Artist" to 3), emptySet(), eff).finalWeight, 0.01f)
        assertEquals(7f, WeightCalculator.evaluate(track, emptyMap(), emptyMap(), mapOf("Overplayed Artist" to 6), emptySet(), eff).finalWeight, 0.01f)

        val bl = WeightCalculator.evaluate(
            track = track,
            topPositions = emptyMap(),
            tooMuchCounts = emptyMap(),
            artistTooMuchCountsByName = mapOf("Overplayed Artist" to 10),
            autoBlacklistedArtistNames = setOf("Overplayed Artist"),
            settings = eff
        )
        assertTrue(bl.isBlacklisted)
        assertEquals(0f, bl.finalWeight, 0.01f)
        assertEquals(0f, bl.inclusionProbability, 0.01f)
    }

    @Test
    fun manualBlacklistSubstringIsCaseInsensitive() {
        val track = TrackMetadata(id = "t1", name = "Song", artistName = "The Annoying Band")
        val settings = AppSettings().copy(
            global = AppSettings().global.copy(manualArtistBlacklist = listOf("annoying"))
        ).resolveFor(ManagedPlaylistRole.MASTER)
        val eval = WeightCalculator.evaluate(track, emptyMap(), emptyMap(), emptyMap(), emptySet(), settings)
        assertTrue(eval.isBlacklisted)
    }

    @Test
    fun weightModifierAndClampAreApplied() {
        val track = TrackMetadata(id = "t1", name = "Song", artistName = "Artist")
        val eff = defaultEffective(1.5f)
        // Too much 1x => -5 * 1.5 = -7.5 => 2.5
        assertEquals(2.5f, WeightCalculator.evaluate(track, emptyMap(), mapOf("t1" to 1), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
        // Too much 2x => -7 * 1.5 = -10.5 => clamped to 0
        assertEquals(0f, WeightCalculator.evaluate(track, emptyMap(), mapOf("t1" to 2), emptyMap(), emptySet(), eff).finalWeight, 0.01f)
    }

    @Test
    fun playlistOverridesTakePrecedenceOverGlobals() {
        val app = AppSettings(
            global = AppSettings().global.copy(
                weightModifier = 1.0f,
                artistBlacklistEnabled = true,
                weighting = WeightingConfig(tooMuchOncePenalty = 5f)
            ),
            master = AppSettings().master.copy(
                overrides = PlaylistOverrideConfig(
                    weightModifierOverride = 2.0f,
                    artistBlacklistOverride = false,
                    deduplicateByTitleAndArtistOverride = false,
                    topTracksCountOverride = 50,
                    weightingOverride = WeightingConfig(tooMuchOncePenalty = 3f)
                )
            )
        )
        val masterEff = app.resolveFor(ManagedPlaylistRole.MASTER)
        val radioEff = app.resolveFor(ManagedPlaylistRole.RADIO)

        assertEquals(2.0f, masterEff.weightModifier, 0.01f)
        assertFalse(masterEff.artistBlacklistEnabled)
        assertFalse(masterEff.deduplicateByTitleAndArtist)
        assertEquals(50, masterEff.topTracksCount)
        assertEquals(3f, masterEff.weighting.tooMuchOncePenalty, 0.01f)

        // Radio still inherits globals
        assertEquals(1.0f, radioEff.weightModifier, 0.01f)
        assertTrue(radioEff.artistBlacklistEnabled)
        assertTrue(radioEff.deduplicateByTitleAndArtist)
        assertEquals(200, radioEff.topTracksCount)
        assertEquals(5f, radioEff.weighting.tooMuchOncePenalty, 0.01f)
    }

    @Test
    fun excludedTitleWordsCheckWorks() {
        assertTrue(WeightCalculator.isTitleExcluded("My Song (Live at Red Rocks)", listOf("Live", "Commentary")))
        assertTrue(WeightCalculator.isTitleExcluded("Alive in Color", listOf("Live")))
        assertFalse(WeightCalculator.isTitleExcluded("Studio Version", listOf("Live", "Documentary")))
    }

    @Test
    fun ignoredOverplayedArtistSkipsAutoBlacklistAndFatigue() {
        val track = TrackMetadata(id = "t1", name = "Song", artistName = "Overplayed Artist")
        val eff = AppSettings().copy(
            global = AppSettings().global.copy(
                weightModifier = 1f,
                ignoredOverplayedArtists = listOf("overplayed artist")
            )
        ).resolveFor(ManagedPlaylistRole.MASTER)

        // Should skip both auto-blacklist and artist fatigue penalty
        val eval = WeightCalculator.evaluate(
            track = track,
            topPositions = emptyMap(),
            tooMuchCounts = emptyMap(),
            artistTooMuchCountsByName = mapOf("Overplayed Artist" to 10),
            autoBlacklistedArtistNames = setOf("Overplayed Artist"),
            settings = eff
        )
        assertFalse(eval.isBlacklisted)
        assertEquals(10f, eval.finalWeight, 0.01f)
        assertTrue(eval.breakdown.isEmpty())
    }

    @Test
    fun notInUserPlaylistsUsesDefaultNineAndSupportsOverrides() {
        val trackIn = TrackMetadata(id = "in1", name = "In Playlist", artistName = "Band")
        val trackOut = TrackMetadata(id = "out1", name = "Discovery", artistName = "Band")
        val userIds = setOf("in1")

        val app = AppSettings(
            radio = AppSettings().radio.copy(
                overrides = PlaylistOverrideConfig(notInUserPlaylistsBaseWeightOverride = 6.5f)
            )
        )
        val masterEff = app.resolveFor(ManagedPlaylistRole.MASTER)
        val radioEff = app.resolveFor(ManagedPlaylistRole.RADIO)

        val inEval = WeightCalculator.evaluate(trackIn, emptyMap(), emptyMap(), emptyMap(), emptySet(), masterEff, userIds)
        assertFalse(inEval.notInUserPlaylist)
        assertEquals(10f, inEval.baseWeight, 0.01f)
        assertEquals(10f, inEval.finalWeight, 0.01f)
        assertEquals(1f, inEval.inclusionProbability, 0.01f)

        val outMasterEval = WeightCalculator.evaluate(trackOut, emptyMap(), emptyMap(), emptyMap(), emptySet(), masterEff, userIds)
        assertTrue(outMasterEval.notInUserPlaylist)
        assertEquals(9f, outMasterEval.baseWeight, 0.01f)
        assertEquals(9f, outMasterEval.finalWeight, 0.01f)
        assertEquals(0.9f, outMasterEval.inclusionProbability, 0.01f)

        val outRadioEval = WeightCalculator.evaluate(trackOut, emptyMap(), emptyMap(), emptyMap(), emptySet(), radioEff, userIds)
        assertTrue(outRadioEval.notInUserPlaylist)
        assertEquals(6.5f, outRadioEval.baseWeight, 0.01f)
        assertEquals(6.5f, outRadioEval.finalWeight, 0.01f)
        assertEquals(0.65f, outRadioEval.inclusionProbability, 0.01f)
    }

    @Test
    fun contentFiltersDefaultOffAndApplyPenaltiesWhenEnabled() {
        val defaultFilter = TrackFilterConfig()
        assertFalse(defaultFilter.genreFilterEnabled)
        assertFalse(defaultFilter.yearFilterEnabled)
        assertFalse(defaultFilter.intensityFilterEnabled)
        assertFalse(defaultFilter.hasAnyActiveFilter)

        val track = TrackMetadata(
            id = "f1",
            name = "Modern Chill",
            artistName = "Synth Band",
            releaseYear = 2023,
            artistGenres = listOf("synthpop", "indie pop"),
            intensityScore = 25,
            bpm = 90
        )

        // Genre filter penalizes non-matching genres by -10 default
        val genreEff = AppSettings(
            global = AppSettings().global.copy(
                filters = TrackFilterConfig(genreFilterEnabled = true, allowedGenres = listOf("metal", "rock"))
            )
        ).resolveFor(ManagedPlaylistRole.MASTER)
        val genreEval = WeightCalculator.evaluate(track, emptyMap(), emptyMap(), emptyMap(), emptySet(), genreEff)
        assertEquals(0f, genreEval.finalWeight, 0.01f)
        assertTrue(genreEval.breakdown.any { it.label == "Genre Filter" })

        // Release Year 1970-1990 penalizes 2023 track by -10 default
        val yearEff = AppSettings(
            global = AppSettings().global.copy(
                filters = TrackFilterConfig(yearFilterEnabled = true, minReleaseYear = 1970, maxReleaseYear = 1990)
            )
        ).resolveFor(ManagedPlaylistRole.MASTER)
        val yearEval = WeightCalculator.evaluate(track, emptyMap(), emptyMap(), emptyMap(), emptySet(), yearEff)
        assertEquals(0f, yearEval.finalWeight, 0.01f)
        assertTrue(yearEval.breakdown.any { it.label.startsWith("Release Year") })

        // Intensity/BPM filter penalizes track outside range
        val intEff = AppSettings(
            global = AppSettings().global.copy(
                filters = TrackFilterConfig(
                    intensityFilterEnabled = true,
                    minIntensity = 60,
                    maxIntensity = 100,
                    minBpm = 120,
                    maxBpm = 180,
                    intensityOutsidePenalty = 6f
                )
            )
        ).resolveFor(ManagedPlaylistRole.MASTER)
        val intEval = WeightCalculator.evaluate(track, emptyMap(), emptyMap(), emptyMap(), emptySet(), intEff)
        assertEquals(4f, intEval.finalWeight, 0.01f)
        assertTrue(intEval.breakdown.any { it.label == "Intensity / BPM" })
    }

    @Test
    fun genreIntensityEstimatorScoresHeavyVsChillAndBlendsBpm() {
        val metal = GenreIntensityEstimator.estimateIntensity(listOf("groove metal", "alternative metal"))
        val chill = GenreIntensityEstimator.estimateIntensity(listOf("ambient", "lo-fi"))
        assertTrue("Expected heavy metal >= 80, got $metal", metal != null && metal >= 80)
        assertTrue("Expected ambient/lo-fi <= 30, got $chill", chill != null && chill <= 30)

        val blended = GenreIntensityEstimator.estimateIntensity(listOf("rock"), bpm = 180)
        assertTrue("Expected fast rock > 70, got $blended", blended != null && blended > 70)

        assertEquals(null, GenreIntensityEstimator.estimateIntensity(emptyList(), bpm = null))
    }
}
