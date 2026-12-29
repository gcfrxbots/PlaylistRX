package com.playlistrx.app.ui.weighting

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightingConfig
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.RxSliderRow
import com.playlistrx.app.ui.components.weightColors
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxTextSecondary
import kotlin.math.roundToInt

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun WeightingScreen(
    settings: AppSettings,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit
) {
    val w = settings.global.weighting
    val mod = settings.global.weightModifier
    var simTooMuch by remember { mutableIntStateOf(1) }
    var simTopRank by remember { mutableIntStateOf(0) }
    var simArtistCount by remember { mutableIntStateOf(0) }

    val simResult = remember(
        simTooMuch, simTopRank, simArtistCount, w, mod,
        settings.global.artistIHearTooMuchEnabled,
        settings.global.artistBlacklistEnabled
    ) {
        WeightCalculator.simulate(
            tooMuchCount = simTooMuch,
            topRankOneBased = if (simTopRank == 0) null else simTopRank,
            artistTooMuchCount = simArtistCount,
            config = w,
            weightModifier = mod,
            artistTooMuchEnabled = settings.global.artistIHearTooMuchEnabled,
            artistBlacklistEnabled = settings.global.artistBlacklistEnabled
        )
    }

    fun updateW(transform: (WeightingConfig) -> WeightingConfig) {
        onUpdateSettings { it.copy(global = it.global.copy(weighting = transform(it.global.weighting))) }
    }

    fun impactHint(basePenalty: Float): String {
        val after = (w.baseWeight - basePenalty * mod).coerceIn(w.minWeight, w.maxWeight)
        val pct = if (w.baseWeight > 0f) ((after / w.baseWeight) * 100f).roundToInt().coerceIn(0, 100) else 0
        return "Drops a fresh song from ${WeightCalculator.trimNum(w.baseWeight)} → ${WeightCalculator.trimNum(after)} ($pct% chance)"
    }

    val strictnessLabel = when {
        mod <= 0.05f -> "Off (all songs keep full weight)"
        mod < 0.8f -> "Gentle (keeps most overplayed songs)"
        mod <= 1.2f -> "Balanced (default)"
        mod <= 1.8f -> "Strict (skips overplayed songs often)"
        else -> "Aggressive (heavily favors fresh tracks)"
    }

    val (simFg, simBg) = weightColors(simResult.finalWeight, simResult.isBlacklisted)

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        item {
            Column {
                Text("Song Weights", style = MaterialTheme.typography.headlineMedium)
                Spacer(Modifier.height(4.dp))
                Text(
                    "Every song starts at ${WeightCalculator.trimNum(w.baseWeight)} (100% chance of making [RX] Master). " +
                        "Penalties subtract from that score — for example, a weight of 6 means a 60% chance of being picked.",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
                )
            }
        }

        // Live Weight Preview
        item {
            RxCard(accentBorder = true) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = "℞  WEIGHT PREVIEW",
                            fontFamily = RxMonoFont,
                            fontSize = 10.sp,
                            fontWeight = FontWeight.Bold,
                            letterSpacing = 1.sp,
                            color = RxRedBright
                        )
                        Spacer(Modifier.height(2.dp))
                        Text(
                            text = if (simResult.isBlacklisted) "Hidden (blacklisted) · 0% chance"
                            else "${(simResult.inclusionProbability * 100).roundToInt()}% chance of making [RX] Master",
                            style = MaterialTheme.typography.bodySmall.copy(color = RxInk)
                        )
                    }
                    Box(
                        modifier = Modifier
                            .clip(RoundedCornerShape(8.dp))
                            .background(simBg)
                            .border(1.dp, simFg.copy(alpha = 0.6f), RoundedCornerShape(8.dp))
                            .padding(horizontal = 14.dp, vertical = 8.dp)
                    ) {
                        Text(
                            text = if (simResult.isBlacklisted) "BLK" else WeightCalculator.trimNum(simResult.finalWeight),
                            fontFamily = RxMonoFont,
                            fontSize = 20.sp,
                            fontWeight = FontWeight.Bold,
                            color = simFg
                        )
                    }
                }

                Spacer(Modifier.height(12.dp))

                Text("Times in \"Songs I Hear Too Much\"", style = MaterialTheme.typography.labelSmall)
                Spacer(Modifier.height(4.dp))
                FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(0 to "0×", 1 to "1×", 2 to "2×", 3 to "3×+").forEach { (v, lbl) ->
                        SimChip(lbl, simTooMuch == v) { simTooMuch = v }
                    }
                }
                Spacer(Modifier.height(8.dp))
                Text("Spotify Most-Played Rank", style = MaterialTheme.typography.labelSmall)
                Spacer(Modifier.height(4.dp))
                FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(0 to "Unranked", 10 to "#10", 75 to "#75", 150 to "#150").forEach { (v, lbl) ->
                        SimChip(lbl, simTopRank == v) { simTopRank = v }
                    }
                }
                Spacer(Modifier.height(8.dp))
                Text("Same Artist Songs in Too Much", style = MaterialTheme.typography.labelSmall)
                Spacer(Modifier.height(4.dp))
                FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(0 to "0", 3 to "3", 6 to "6", 10 to "10+").forEach { (v, lbl) ->
                        SimChip(lbl, simArtistCount == v) { simArtistCount = v }
                    }
                }
            }
        }

        // Overall Strictness & Scale
        item {
            RxCard {
                RxSectionHeader(
                    "Overall Strictness & Scale",
                    "Controls how strongly all penalties below affect every song"
                )
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Overall Strictness (Modifier)",
                    valueText = "${WeightCalculator.trimNum(mod)}×",
                    value = mod,
                    valueRange = 0f..3f,
                    subtitle = "$strictnessLabel. Multiplies every penalty below.",
                    onValueChange = { v ->
                        onUpdateSettings {
                            it.copy(global = it.global.copy(weightModifier = WeightCalculator.roundTenth(v)))
                        }
                    }
                )
                RxDivider()
                RxSliderRow(
                    title = "Starting Weight",
                    valueText = WeightCalculator.trimNum(w.baseWeight),
                    value = w.baseWeight,
                    valueRange = 1f..20f,
                    subtitle = "Score assigned to a fresh song with no penalties.",
                    onValueChange = { v -> updateW { it.copy(baseWeight = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Lowest Allowed Weight (Floor)",
                    valueText = WeightCalculator.trimNum(w.minWeight),
                    value = w.minWeight,
                    valueRange = 0f..5f,
                    subtitle = "Raise above 0 if you never want non-blacklisted songs fully dropped.",
                    onValueChange = { v -> updateW { it.copy(minWeight = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Highest Allowed Weight (Ceiling)",
                    valueText = WeightCalculator.trimNum(w.maxWeight),
                    value = w.maxWeight,
                    valueRange = 5f..20f,
                    onValueChange = { v -> updateW { it.copy(maxWeight = WeightCalculator.roundTenth(v)) } }
                )
            }
        }

        // Songs in "Songs I Hear Too Much"
        item {
            RxCard {
                RxSectionHeader(
                    "Songs in \"Songs I Hear Too Much\"",
                    "Add a song more than once in Spotify to reduce its odds even further"
                )
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Listed Once (1×)",
                    valueText = "-${WeightCalculator.trimNum(w.tooMuchOncePenalty)}",
                    value = w.tooMuchOncePenalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.tooMuchOncePenalty),
                    onValueChange = { v -> updateW { it.copy(tooMuchOncePenalty = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Listed Twice (2×)",
                    valueText = "-${WeightCalculator.trimNum(w.tooMuchTwicePenalty)}",
                    value = w.tooMuchTwicePenalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.tooMuchTwicePenalty),
                    onValueChange = { v -> updateW { it.copy(tooMuchTwicePenalty = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Listed 3 or More Times (3×+)",
                    valueText = "-${WeightCalculator.trimNum(w.tooMuchThreePlusPenalty)}",
                    value = w.tooMuchThreePlusPenalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.tooMuchThreePlusPenalty),
                    onValueChange = { v -> updateW { it.copy(tooMuchThreePlusPenalty = WeightCalculator.roundTenth(v)) } }
                )
            }
        }

        // Your Most-Played Spotify Songs
        item {
            RxCard {
                RxSectionHeader(
                    "Your Most-Played Spotify Songs",
                    "Automatic penalties based on your Spotify listening history"
                )
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Top Tier Cutoff",
                    valueText = "#1–${w.topTier1MaxRank}",
                    value = w.topTier1MaxRank.toFloat(),
                    valueRange = 10f..100f,
                    subtitle = "Your very most-played tracks.",
                    onValueChange = { v -> updateW { it.copy(topTier1MaxRank = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Top Tier Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.topTier1Penalty)}",
                    value = w.topTier1Penalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.topTier1Penalty),
                    onValueChange = { v -> updateW { it.copy(topTier1Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Second Tier Cutoff",
                    valueText = "#${w.topTier1MaxRank + 1}–${w.topTier2MaxRank}",
                    value = w.topTier2MaxRank.toFloat(),
                    valueRange = 50f..200f,
                    onValueChange = { v -> updateW { it.copy(topTier2MaxRank = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Second Tier Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.topTier2Penalty)}",
                    value = w.topTier2Penalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.topTier2Penalty),
                    onValueChange = { v -> updateW { it.copy(topTier2Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Third Tier Cutoff",
                    valueText = "#${w.topTier2MaxRank + 1}–${w.topTier3MaxRank}",
                    value = w.topTier3MaxRank.toFloat(),
                    valueRange = 100f..500f,
                    onValueChange = { v -> updateW { it.copy(topTier3MaxRank = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Third Tier Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.topTier3Penalty)}",
                    value = w.topTier3Penalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.topTier3Penalty),
                    onValueChange = { v -> updateW { it.copy(topTier3Penalty = WeightCalculator.roundTenth(v)) } }
                )
            }
        }

        // Overplayed Artists & Auto-Blacklist
        item {
            RxCard {
                RxSectionHeader(
                    "Overplayed Artists & Auto-Blacklist",
                    "Applies to ALL songs by an artist when several of their tracks are in Too Much"
                )
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Level 1 Minimum Songs",
                    valueText = "${w.artistTooMuchTier1MinSongs}+",
                    value = w.artistTooMuchTier1MinSongs.toFloat(),
                    valueRange = 1f..10f,
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier1MinSongs = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Level 1 Artist Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.artistTooMuchTier1Penalty)}",
                    value = w.artistTooMuchTier1Penalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.artistTooMuchTier1Penalty),
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier1Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Level 2 Minimum Songs",
                    valueText = "${w.artistTooMuchTier2MinSongs}+",
                    value = w.artistTooMuchTier2MinSongs.toFloat(),
                    valueRange = 2f..15f,
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier2MinSongs = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Level 2 Artist Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.artistTooMuchTier2Penalty)}",
                    value = w.artistTooMuchTier2Penalty,
                    valueRange = 0f..10f,
                    subtitle = impactHint(w.artistTooMuchTier2Penalty),
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier2Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Auto-Blacklist Threshold",
                    valueText = "${w.artistBlacklistMinSongs}+",
                    value = w.artistBlacklistMinSongs.toFloat(),
                    valueRange = 3f..30f,
                    subtitle = "Once an artist hits this many songs in Too Much, all of their tracks are blocked from [RX] playlists.",
                    onValueChange = { v -> updateW { it.copy(artistBlacklistMinSongs = v.roundToInt()) } }
                )
            }
        }

        item {
            RxSecondaryButton(
                text = "Reset Weights to Defaults",
                onClick = {
                    onUpdateSettings {
                        it.copy(global = it.global.copy(weightModifier = 1.0f, weighting = WeightingConfig()))
                    }
                },
                modifier = Modifier.fillMaxWidth()
            )
            Spacer(Modifier.height(12.dp))
        }
    }
}

@Composable
private fun SimChip(label: String, selected: Boolean, onClick: () -> Unit) {
    Box(
        modifier = Modifier
            .clip(RoundedCornerShape(6.dp))
            .background(if (selected) RxRedWash else RxSurface)
            .border(1.dp, if (selected) RxRed else RxBorder, RoundedCornerShape(6.dp))
            .clickable { onClick() }
            .padding(horizontal = 12.dp, vertical = 6.dp)
    ) {
        Text(
            text = label,
            fontFamily = RxMonoFont,
            fontSize = 11.sp,
            fontWeight = if (selected) FontWeight.Bold else FontWeight.Normal,
            color = if (selected) RxRedBright else RxTextSecondary
        )
    }
}
