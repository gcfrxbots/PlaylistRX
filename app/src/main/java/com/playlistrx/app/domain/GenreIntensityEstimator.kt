package com.playlistrx.app.domain

import kotlin.math.roundToInt

/**
 * Estimates a baseline 0..100 intensity score from Spotify artist genres (and optionally BPM)
 * when audio-feature lookup services (ReccoBeats) do not have a track indexed.
 */
object GenreIntensityEstimator {

    private val TIER_KEYWORDS: List<Pair<String, Int>> = listOf(
        // Very intense (88)
        "death metal" to 92,
        "deathcore" to 92,
        "grindcore" to 93,
        "thrash" to 90,
        "metalcore" to 89,
        "groove metal" to 88,
        "heavy metal" to 88,
        "nu metal" to 86,
        "alternative metal" to 86,
        "screamo" to 88,
        "hardstyle" to 90,
        "gabber" to 92,
        "dubstep" to 84,
        "drum and bass" to 84,
        "dnb" to 84,
        "hardcore" to 90,
        "industrial" to 84,
        "metal" to 86,
        "punk" to 84,
        // High energy (74)
        "hard rock" to 78,
        "post-grunge" to 74,
        "grunge" to 74,
        "pop punk" to 76,
        "emo" to 72,
        "garage rock" to 74,
        "hyperpop" to 78,
        "techno" to 76,
        "trance" to 74,
        "edm" to 76,
        "electro" to 74,
        "house" to 72,
        "trap" to 72,
        "rap" to 68,
        "hip hop" to 66,
        "rock" to 68,
        // Moderate (58)
        "indie rock" to 60,
        "classic rock" to 60,
        "country rock" to 60,
        "reggaeton" to 64,
        "synthpop" to 58,
        "new wave" to 56,
        "britpop" to 58,
        "ska" to 64,
        "dance" to 66,
        "funk" to 58,
        "disco" to 62,
        "latin" to 60,
        "alternative" to 58,
        "pop" to 56,
        // Mellow (40)
        "indie pop" to 44,
        "dream pop" to 34,
        "shoegaze" to 42,
        "bossa nova" to 32,
        "soft rock" to 40,
        "singer-songwriter" to 36,
        "r&b" to 42,
        "soul" to 40,
        "blues" to 42,
        "reggae" to 42,
        "country" to 44,
        "jazz" to 38,
        "indie" to 46,
        // Chill (22)
        "ambient" to 16,
        "meditation" to 12,
        "sleep" to 10,
        "lo-fi" to 22,
        "lofi" to 22,
        "chill" to 24,
        "downtempo" to 26,
        "trip hop" to 30,
        "new age" to 18,
        "acoustic" to 26,
        "folk" to 28,
        "classical" to 24,
        "piano" to 20,
        "instrumental" to 26,
        "soundtrack" to 30,
        "ballad" to 26
    ).sortedByDescending { it.first.length }

    fun estimateIntensity(genres: List<String>, bpm: Int? = null): Int? {
        val scores = mutableListOf<Int>()
        for (raw in genres) {
            val g = raw.trim().lowercase()
            if (g.isEmpty()) continue
            val match = TIER_KEYWORDS.firstOrNull { (kw, _) -> g.contains(kw) }
            if (match != null) scores += match.second
        }

        val genreAvg = if (scores.isNotEmpty()) scores.average().toFloat() else null
        val tempoScore = if (bpm != null && bpm > 0) {
            ((bpm - 60f) / 140f).coerceIn(0f, 1f) * 100f
        } else null

        return when {
            genreAvg != null && tempoScore != null -> (genreAvg * 0.78f + tempoScore * 0.22f).roundToInt().coerceIn(0, 100)
            genreAvg != null -> genreAvg.roundToInt().coerceIn(0, 100)
            tempoScore != null -> tempoScore.roundToInt().coerceIn(0, 100)
            else -> null
        }
    }
}
