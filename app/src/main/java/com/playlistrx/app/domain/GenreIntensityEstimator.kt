package com.playlistrx.app.domain

import kotlin.math.roundToInt

/**
 * Guaranteed 100%-coverage behind-the-scenes Song Intensity & Genre engine (scores 1..100):
 * - Tier 1: Psychoacoustic score from ReccoBeats (energy + loudness + electricness + light tempo,
 *           with acoustic-chill dampening so double-time chill songs score < 30).
 * - Tier 2: Granular genre scoring across Spotify, Wikipedia, and Apple Music/iTunes tags.
 * - Tier 3: Embedded offline artist knowledge base (~240+ artists across metal/rock/EDM/pop/chill)
 *           so major artists still score accurately even if every external API fails or is offline.
 * - Tier 4: Per-song title & album lexical modifiers (e.g. "(Acoustic)", "Unplugged", "Piano",
 *           "Lullaby", "Slowed" vs "Hardstyle", "Club Mix", "Metal", "Dubstep").
 * - Tier 5: Deterministic midrange fallback (46..54) so EVERY track is guaranteed a 1..100 score.
 */
object GenreIntensityEstimator {

    val TIER_KEYWORDS: List<Pair<String, Int>> = listOf(
        // Extreme / Heavy Metal & Hardcore (86–96)
        "grindcore" to 96,
        "deathcore" to 95,
        "death metal" to 94,
        "black metal" to 94,
        "thrash metal" to 93,
        "thrash" to 92,
        "speed metal" to 92,
        "metalcore" to 91,
        "mathcore" to 92,
        "gabber" to 94,
        "hardstyle" to 91,
        "hardcore punk" to 91,
        "post-hardcore" to 85,
        "hardcore" to 90,
        "groove metal" to 90,
        "heavy metal" to 89,
        "power metal" to 88,
        "progressive metal" to 85,
        "sludge metal" to 88,
        "doom metal" to 82,
        "post-metal" to 82,
        "nu metal" to 88,
        "rap metal" to 88,
        "industrial metal" to 90,
        "alternative metal" to 86,
        "glam metal" to 82,
        "symphonic metal" to 85,
        "gothic metal" to 83,
        "folk metal" to 84,
        "screamo" to 89,
        "metal" to 88,

        // Punk, Hard Rock, Grunge & Aggressive Electronic (74–87)
        "drum and bass" to 85,
        "dnb" to 85,
        "jungle" to 82,
        "dubstep" to 86,
        "brostep" to 89,
        "riddim" to 88,
        "phonk" to 84,
        "industrial" to 84,
        "breakcore" to 88,
        "big beat" to 80,
        "punk rock" to 84,
        "skate punk" to 85,
        "street punk" to 86,
        "pop punk" to 79,
        "punk" to 83,
        "hard rock" to 82,
        "arena rock" to 74,
        "stoner rock" to 78,
        "garage rock" to 76,
        "grunge" to 80,
        "post-grunge" to 77,
        "emo" to 73,
        "hyperpop" to 79,
        "hard techno" to 86,
        "acid techno" to 83,
        "techno" to 78,
        "psytrance" to 83,
        "trance" to 75,
        "big room" to 82,
        "electro house" to 78,
        "edm" to 77,
        "electro" to 73,
        "rage" to 82,
        "drill" to 76,
        "trap metal" to 90,
        "trap" to 72,

        // Upbeat Rock, Hip-Hop, Dance & Pop (52–72)
        "hip hop" to 66,
        "hip-hop" to 66,
        "gangsta rap" to 70,
        "east coast hip hop" to 66,
        "west coast hip hop" to 65,
        "southern hip hop" to 68,
        "rap" to 68,
        "house" to 71,
        "tech house" to 73,
        "deep house" to 58,
        "tropical house" to 52,
        "dance-pop" to 68,
        "electropop" to 62,
        "dance" to 67,
        "disco" to 63,
        "nu-disco" to 60,
        "funk" to 60,
        "ska" to 66,
        "reggaeton" to 65,
        "afrobeats" to 58,
        "k-pop" to 66,
        "j-pop" to 65,
        "j-rock" to 76,
        "alternative rock" to 66,
        "indie rock" to 58,
        "classic rock" to 63,
        "glam rock" to 68,
        "psychedelic rock" to 58,
        "progressive rock" to 62,
        "art rock" to 54,
        "heartland rock" to 60,
        "country rock" to 60,
        "blues rock" to 64,
        "pop rock" to 62,
        "power pop" to 66,
        "britpop" to 60,
        "post-punk" to 66,
        "new wave" to 58,
        "synth-pop" to 58,
        "synthpop" to 58,
        "synthwave" to 64,
        "electronic" to 62,
        "rock" to 67,
        "latin" to 58,
        "alternative" to 56,
        "pop" to 55,

        // Mellow, Indie, R&B, Country, Jazz (30–48)
        "alternative r&b" to 38,
        "contemporary r&b" to 44,
        "neo soul" to 36,
        "r&b" to 42,
        "soul" to 42,
        "motown" to 52,
        "gospel" to 48,
        "indie pop" to 43,
        "bedroom pop" to 32,
        "art pop" to 42,
        "dark pop" to 44,
        "chamber pop" to 34,
        "baroque pop" to 38,
        "shoegaze" to 40,
        "country" to 45,
        "americana" to 40,
        "bluegrass" to 48,
        "blues" to 42,
        "reggae" to 40,
        "dub" to 38,
        "soft rock" to 38,
        "yacht rock" to 40,
        "adult contemporary" to 36,
        "indie" to 45,

        // Chill, Acoustic, Folk, Ambient, Classical (8–32)
        "sleep" to 8,
        "meditation" to 10,
        "drone" to 14,
        "ambient" to 15,
        "new age" to 17,
        "new-age" to 17,
        "lo-fi" to 19,
        "lofi" to 19,
        "chillhop" to 20,
        "chillwave" to 25,
        "chillout" to 20,
        "chill" to 21,
        "slowcore" to 21,
        "sadcore" to 20,
        "dream pop" to 27,
        "downtempo" to 25,
        "trip hop" to 30,
        "trip-hop" to 30,
        "folktronica" to 28,
        "indie folk" to 26,
        "contemporary folk" to 25,
        "folk rock" to 38,
        "folk" to 26,
        "singer-songwriter" to 30,
        "singer/songwriter" to 30,
        "acoustic" to 23,
        "bossa nova" to 26,
        "vocal jazz" to 26,
        "cool jazz" to 26,
        "smooth jazz" to 28,
        "jazz" to 34,
        "classical" to 20,
        "neoclassical" to 20,
        "orchestral" to 26,
        "opera" to 32,
        "choral" to 18,
        "piano" to 18,
        "lullaby" to 10,
        "easy listening" to 24,
        "lounge" to 25,
        "ballad" to 25,
        "soundtrack" to 32,
        "score" to 30,
        "instrumental" to 26
    ).sortedByDescending { it.first.length }

    /**
     * Offline artist baseline map (normalized lowercase alphanumeric artist name -> intensity 1..100).
     * Ensures popular metal/rock/EDM vs chill/folk/ambient/jazz artists get accurate scores even with 0 network.
     */
    private val KNOWN_ARTIST_BASELINES: Map<String, Int> = buildMap {
        fun addAll(score: Int, vararg names: String) {
            for (n in names) put(normalizeName(n), score)
        }
        // Heavy Metal / Metalcore / Nu-Metal / Hardcore (85–95)
        addAll(
            93,
            "Slipknot", "Slayer", "Cannibal Corpse", "Meshuggah", "Lamb of God",
            "Pantera", "Lorna Shore", "Knock Loose", "Knocked Loose", "Whitechapel",
            " Thy Art Is Murder", "Parkway Drive", "August Burns Red", "Architects",
            "Killswitch Engage", "As I Lay Dying", "Trivium", "Gojira", "Mastodon",
            "Sepultura", " Kreator", "Testament", "Exodus", "Anthrax", "Megadeth",
            "Children of Bodom", "Amon Amarth", "Behemoth", "Opeth", "Converge"
        )
        addAll(
            90,
            "Five Finger Death Punch", "Disturbed", "Korn", "System of a Down",
            "Rage Against the Machine", "Avenged Sevenfold", "Bullet for My Valentine",
            "Bring Me The Horizon", "A Day to Remember", "Motionless in White",
            "Ice Nine Kills", "Pierce the Veil", "Sleeping With Sirens", "Asking Alexandria",
            "Beartooth", "I Prevail", "Wage War", "Bad Omens", "Spiritbox",
            "Rammstein", "Rob Zombie", "Marilyn Manson", "Mudvayne", "Static-X",
            "Godsmack", "Drowning Pool", "Papa Roach", "Limp Bizkit", "Deftones",
            "Metallica", "Iron Maiden", "Judas Priest", "Motorhead", "Motörhead",
            "Sabaton", "Powerwolf", "DragonForce", "Nightwish", " Dio", "Ozzy Osbourne",
            "Black Sabbath", "Tool", "A Perfect Circle", "Nine Inch Nails", "Ministry"
        )
        // Hard Rock / Grunge / Punk / Post-Grunge (76–85)
        addAll(
            82,
            "Linkin Park", "Breaking Benjamin", "Three Days Grace", "Skillet",
            "Shinedown", "Seether", "Chevelle", "Halestorm", "The Pretty Reckless",
            "Volbeat", "Alter Bridge", "Staind", "Puddle of Mudd", "Saliva",
            "AC/DC", "Guns N' Roses", "Van Halen", "Motley Crue", "Mötley Crüe",
            "Def Leppard", "Aerosmith", "Kiss", "Deep Purple", "Led Zeppelin",
            "Foo Fighters", "Nirvana", "Alice in Chains", "Soundgarden", "Pearl Jam",
            "Stone Temple Pilots", "Audioslave", "Queens of the Stone Age", "Royal Blood",
            "Muse", "The Offspring", "Rise Against", "Bad Religion", "NOFX", "Rancid",
            "Sum 41", "Blink-182", "Green Day", "My Chemical Romance", "Fall Out Boy",
            "Paramore", "The Stooges", "Ramones", "Sex Pistols", "The Clash",
            "Skrillex", "The Prodigy", "Pendulum", "Knife Party", "Excision", "Subtronics"
        )
        // Rock / Indie Rock / Pop-Rock / Upbeat Electronic / Hip-Hop (60–75)
        addAll(
            70,
            "The Killers", "Arctic Monkeys", "The Strokes", "The White Stripes",
            "Franz Ferdinand", "Kasabian", "Kings of Leon", "Cage the Elephant",
            "Red Hot Chili Peppers", "Weezer", "Jimmy Eat World", "The Black Keys",
            "Imagine Dragons", "Twenty One Pilots", "OneRepublic", "Maroon 5",
            "Daft Punk", "Justice", "The Chemical Brothers", "Calvin Harris", "Avicii",
            "David Guetta", "Tiesto", "Tiësto", "Zedd", "Martin Garrix", "Deadmau5",
            "Eminem", "Kendrick Lamar", "Kanye West", "Travis Scott", "Playboi Carti",
            "50 Cent", "Jay-Z", "DMX", "Run the Jewels", "Beastie Boys", "Outkast",
            "The Weeknd", "Dua Lipa", "Lady Gaga", "Charli XCX"
        )
        // Midtempo Pop / Classic Rock / Indie (46–59)
        addAll(
            54,
            "Queen", "The Beatles", "The Rolling Stones", "Fleetwood Mac", "Eagles",
            "Tom Petty", "Bruce Springsteen", "Billy Joel", "Elton John", "David Bowie",
            "Pink Floyd", "Radiohead", "Coldplay", "U2", "Oasis", "Blur", "The Cure",
            "Depeche Mode", "New Order", "The Smiths", "Talking Heads", "Tame Impala",
            "MGMT", "Vampire Weekend", "Foster the People", "Glass Animals", "Gorillaz",
            "Taylor Swift", "Harry Styles", "Olivia Rodrigo", "Sabrina Carpenter",
            "Post Malone", "Drake", "J. Cole", "Tyler, The Creator"
        )
        // Mellow / Chill Pop / R&B / Dream Pop / Soft Indie (24–38)
        addAll(
            29,
            "Billie Eilish", "Lana Del Rey", "Lorde", "Hozier", "vance joy",
            "The Lumineers", "Mumford & Sons", "Of Monsters and Men", "agnes obel",
            "Frank Ocean", "SZA", "Daniel Caesar", "H.E.R.", "Khalid", "Giveon",
            "Brent Faiyaz", "Steve Lacy", "Joji", "Rex Orange County", "Clairo",
            "beabadoobee", "girl in red", "Boygenius", "Phoebe Bridgers", "Mitski",
            "Mac DeMarco", "Men I Trust", "Khruangbin", "Toro y Moi", "Beach House",
            "Cigarettes After Sex", "Mazzy Star", "Cocteau Twins", "Slowdive",
            "John Mayer", "Jack Johnson", "Jason Mraz", "Ed Sheeran", "Lewis Capaldi",
            "Adele", "Sam Smith", "Sade", "Amy Winehouse", " Alicia Keys"
        )
        // Deep Chill / Indie Folk / Acoustic / Ambient / Lo-Fi / Classical / Jazz (12–24)
        addAll(
            19,
            "Bon Iver", "Iron & Wine", "Sufjan Stevens", "Novo Amor", "Elliott Smith",
            "Nick Drake", "Simon & Garfunkel", "James Taylor", "Cat Stevens", "Joni Mitchell",
            "Fleet Foxes", "The Paper Kites", "Gregory Alan Isakov", "Jose Gonzalez",
            "José González", "Ben Howard", "Damien Rice", " Passenger", "Norah Jones",
            "Diana Krall", "Chet Baker", "Bill Evans", "Miles Davis", "John Coltrane",
            "Stan Getz", "Ella Fitzgerald", "Louis Armstrong", "Nat King Cole",
            "Lofi Girl", "ChilledCow", "Nujabes", "Jinsang", "Idealism", "Kupla",
            "Tycho", "Boards of Canada", "Brian Eno", "Stars of the Lid", "Hammock",
            "Sigur Ros", "Sigur Rós", "Explosions in the Sky", " Olafur Arnalds",
            "Ólafur Arnalds", "Nils Frahm", "Max Richter", "Ludovico Einaudi", "Yiruma",
            "Hans Zimmer", "John Williams", "Howard Shore", "Joe Hisaishi", "Enya",
            "Frederic Chopin", "Frédéric Chopin", "Claude Debussy", "Erik Satie",
            "Johann Sebastian Bach", "Wolfgang Amadeus Mozart", "Ludwig van Beethoven"
        )
    }

    private val CHILL_TITLE_KEYWORDS = listOf(
        "acoustic", "unplugged", "stripped", "piano version", "piano solo",
        "lullaby", "slowed", "reverb", "lo-fi", "lofi", "chill mix",
        "ambient", "meditation", "sleep", "ballad", "adagio", "nocturne",
        "clair de lune", "gymnopedie", "gymnopédie", "prelude", "acoustic version"
    )

    private val HEAVY_TITLE_KEYWORDS = listOf(
        "hardstyle", "metal version", "heavy metal", "dubstep", "club mix",
        "vip mix", "festival mix", "rave", "phonk", "hardcore", "thrash",
        "breakdown", "mosh"
    )

    private val WIKI_MUSIC_INDICATORS = listOf(
        "band", "musical", "musician", "singer", "songwriter", "rapper",
        "vocalist", "composer", "orchestra", "quartet", "trio", "duo",
        "dj", "disc jockey", "record producer", "records", "artists",
        "rock", "metal", "pop", "jazz", "hip hop", "hip-hop", "electronic",
        "folk", "country", "blues", "punk", "soul", "r&b", "classical"
    )

    /**
     * Psychoacoustic 1..100 score when ReccoBeats returns full audio features.
     * Combines energy, loudness (dB), electricness (1 - acousticness), and light tempo,
     * with acoustic-chill dampening so double-time chill songs (e.g. ocean eyes, Holocene) score < 30.
     */
    fun computePsychoacousticIntensity(
        energy: Double,
        loudness: Double? = null,
        acousticness: Double? = null,
        tempo: Double? = null
    ): Int {
        val e = energy.coerceIn(0.0, 1.0)
        val loudNorm = if (loudness != null) ((loudness + 24.0) / 21.0).coerceIn(0.0, 1.0) else e
        val electricNorm = if (acousticness != null) (1.0 - acousticness.coerceIn(0.0, 1.0)) else e
        val tempoNorm = if (tempo != null && tempo > 0.0) ((tempo - 65.0) / 125.0).coerceIn(0.0, 1.0) else 0.5

        var raw = 0.56 * e + 0.22 * loudNorm + 0.16 * electricNorm + 0.06 * tempoNorm

        // Dampen delicate acoustic/chill tracks that happen to have double-time BPM or modern loudness mastering
        if (acousticness != null && acousticness >= 0.60 && e <= 0.48) {
            raw *= 0.62
        } else if (acousticness != null && acousticness >= 0.78 && e <= 0.58) {
            raw *= 0.76
        }

        // Reinforce loud, non-acoustic high-energy rock/metal/EDM
        if (e >= 0.85 && (acousticness == null || acousticness <= 0.05) && (loudness == null || loudness >= -7.5)) {
            raw = maxOf(raw, 0.86 + (e - 0.85) * 0.85)
        }

        return (raw * 100.0).roundToInt().coerceIn(1, 100)
    }

    /**
     * Estimates intensity from genres + optional BPM (returns null only if both are empty/unmatched).
     */
    fun estimateIntensity(genres: List<String>, bpm: Int? = null): Int? {
        val scores = scoreGenreList(genres)
        val genreAvg = if (scores.isNotEmpty()) scores.average().toFloat() else null
        val tempoScore = if (bpm != null && bpm > 0) {
            ((bpm - 65f) / 125f).coerceIn(0f, 1f) * 100f
        } else null

        return when {
            genreAvg != null && tempoScore != null -> {
                // Only nudge 14% toward tempo so double-time chill songs stay chill
                (genreAvg * 0.86f + tempoScore * 0.14f).roundToInt().coerceIn(1, 100)
            }
            genreAvg != null -> genreAvg.roundToInt().coerceIn(1, 100)
            tempoScore != null -> (38f + tempoScore * 0.35f).roundToInt().coerceIn(1, 100)
            else -> null
        }
    }

    /**
     * Guaranteed 1..100 intensity score for ANY track — NEVER returns null even if all APIs fail.
     */
    fun computeGuaranteedIntensity(track: TrackMetadata): Int {
        track.intensityScore?.let { return it.coerceIn(1, 100) }

        val genreScores = scoreGenreList(track.artistGenres)
        val genreEstimate = if (genreScores.isNotEmpty()) genreScores.average().toFloat() else null
        val artistKnown = lookupKnownArtistBaseline(track.artistName)?.toFloat()
        val artistLexical = inferArtistNameClue(track.artistName)?.toFloat()

        var score: Float = when {
            genreEstimate != null && artistKnown != null -> genreEstimate * 0.65f + artistKnown * 0.35f
            genreEstimate != null -> genreEstimate
            artistKnown != null -> artistKnown
            artistLexical != null -> artistLexical
            else -> {
                // Total-offline unknown-artist baseline: midrange 50 nudged slightly by track length
                when {
                    track.durationMs > 420_000L -> 44f
                    track.durationMs in 1L..145_000L -> 54f
                    else -> 50f
                }
            }
        }

        // Light BPM blend if available (12% weight so tempo never overpowers genre)
        val bpm = track.bpm
        if (bpm != null && bpm > 0) {
            val tempoScore = ((bpm - 65f) / 125f).coerceIn(0f, 1f) * 100f
            score = score * 0.88f + tempoScore * 0.12f
        }

        // Per-song title & album modifiers (e.g., an acoustic version by a rock band!)
        val combinedTitle = "${track.name} ${track.albumName.orEmpty()}".lowercase()
        val hasChillTitle = CHILL_TITLE_KEYWORDS.any { combinedTitle.contains(it) }
        val hasHeavyTitle = HEAVY_TITLE_KEYWORDS.any { combinedTitle.contains(it) }

        if (hasChillTitle && !hasHeavyTitle) {
            score = minOf(score * 0.58f, score - 20f).coerceAtLeast(12f)
        } else if (hasHeavyTitle && !hasChillTitle) {
            score = maxOf(score + 16f, 78f).coerceAtMost(96f)
        }

        return score.roundToInt().coerceIn(1, 100)
    }

    /**
     * Extracts clean music genres from a Wikipedia page's short description + category titles.
     * Returns emptyList() if the Wikipedia page is NOT about a musical artist/band (e.g. "Slip knot" -> "Type of knot").
     */
    fun extractGenresFromWikiText(description: String, categories: List<String>): List<String> {
        val haystacks = buildList {
            if (description.isNotBlank()) add(description.lowercase())
            categories.forEach { c ->
                val cleaned = c.removePrefix("Category:").trim().lowercase()
                if (cleaned.isNotBlank()) add(cleaned)
            }
        }
        if (haystacks.isEmpty()) return emptyList()

        val isMusicPage = haystacks.any { line ->
            WIKI_MUSIC_INDICATORS.any { ind -> line.contains(ind) }
        }
        if (!isMusicPage) return emptyList()

        val found = linkedSetOf<String>()
        for (line in haystacks) {
            var remaining = line
            for ((kw, _) in TIER_KEYWORDS) {
                // Match whole-word boundary so "pop" doesn't match inside "popular" or "episcopal"
                if (containsWholeKeyword(remaining, kw)) {
                    found += kw
                    remaining = remaining.replace(kw, " ")
                }
            }
        }
        return found.take(8)
    }

    private fun containsWholeKeyword(text: String, keyword: String): Boolean {
        var idx = text.indexOf(keyword)
        while (idx >= 0) {
            val beforeOk = idx == 0 || !text[idx - 1].isLetterOrDigit()
            val end = idx + keyword.length
            val afterOk = end >= text.length || !text[end].isLetterOrDigit()
            if (beforeOk && afterOk) return true
            idx = text.indexOf(keyword, idx + 1)
        }
        return false
    }

    private fun scoreGenreList(genres: List<String>): List<Int> {
        val scores = mutableListOf<Int>()
        for (raw in genres) {
            val g = raw.trim().lowercase()
            if (g.isEmpty()) continue
            val match = TIER_KEYWORDS.firstOrNull { (kw, _) -> containsWholeKeyword(g, kw) }
            if (match != null) scores += match.second
        }
        return scores
    }

    private fun lookupKnownArtistBaseline(artistName: String): Int? {
        if (artistName.isBlank()) return null
        val norm = normalizeName(artistName)
        if (norm.isEmpty()) return null
        KNOWN_ARTIST_BASELINES[norm]?.let { return it }
        // Handle collaborations like "Five Finger Death Punch, Kenny Wayne Shepherd"
        val primary = artistName.split(",", "&", " feat.", " ft.", " featuring ", ignoreCase = true)
            .firstOrNull()?.let(::normalizeName).orEmpty()
        if (primary.isNotEmpty()) {
            KNOWN_ARTIST_BASELINES[primary]?.let { return it }
        }
        return null
    }

    private fun inferArtistNameClue(artistName: String): Int? {
        val lower = artistName.lowercase()
        return when {
            listOf("lofi", "lo-fi", "ambient", "sleep", "relax", "meditation", "orchestra", "philharmonic", "symphony", "piano", "quartet", "choral").any { lower.contains(it) } -> 20
            listOf("acoustic", "folk", "jazz", "bossa").any { lower.contains(it) } -> 28
            listOf("death", "corpse", "slayer", "metal", "thrash", "gore", "necro").any { lower.contains(it) } -> 88
            else -> null
        }
    }

    private fun normalizeName(s: String): String =
        s.lowercase().trim().removePrefix("the ").filter { it.isLetterOrDigit() }
}
