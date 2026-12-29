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
import androidx.compose.foundation.shape.CircleShape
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
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import kotlin.math.roundToInt

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun WeightingScreen(
    settings: AppSettings,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit
) {
    val w = settings.global.weighting
    var simTooMuch by remember { mutableIntStateOf(1) }
    var simTopRank by remember { mutableIntStateOf(0) } // 0 = none, 10, 75, 150
    var simArtistCount by remember { mutableIntStateOf(0) }

    val simResult = remember(
        simTooMuch, simTopRank, simArtistCount, w,
        settings.global.weightModifier,
        settings.global.artistIHearTooMuchEnabled,
        settings.global.artistBlacklistEnabled
    ) {
        WeightCalculator.simulate(
            tooMuchCount = simTooMuch,
            topRankOneBased = if (simTopRank == 0) null else simTopRank,
            artistTooMuchCount = simArtistCount,
            config = w,
            weightModifier = settings.global.weightModifier,
            artistTooMuchEnabled = settings.global.artistIHearTooMuchEnabled,
            artistBlacklistEnabled = settings.global.artistBlacklistEnabled
        )
    }

    fun updateW(transform: (WeightingConfig) -> WeightingConfig) {
        onUpdateSettings { it.copy(global = it.global.copy(weighting = transform(it.global.weighting))) }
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
                Text("Dosage & Weighting", style = MaterialTheme.typography.headlineMedium)
                Spacer(Modifier.height(2.dp))
                Text(
                    "Configure exact song weights, penalties, and blacklist thresholds.",
                    style = MaterialTheme.typography.bodySmall
                )
            }
        }

        // Live Dosage Simulator
        item {
            RxCard(accentBorder = true) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = "℞  LIVE DOSAGE SIMULATOR",
                            fontFamily = RxMonoFont,
                            fontSize = 10.sp,
                            fontWeight = FontWeight.Bold,
                            letterSpacing = 1.sp,
                            color = RxRedBright
                        )
                        Spacer(Modifier.height(2.dp))
                        Text(
                            text = if (simResult.isBlacklisted) "Blacklisted · 0% chance"
                            else "${(simResult.inclusionProbability * 100).roundToInt()}% chance of inclusion in Master",
                            style = MaterialTheme.typography.bodySmall.copy(color = RxCream)
                        )
                    }
                    Box(
                        modifier = Modifier
                            .clip(RoundedCornerShape(12.dp))
                            .background(simBg)
                            .border(1.dp, simFg.copy(alpha = 0.5f), RoundedCornerShape(12.dp))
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

                Text("Too Much Count", style = MaterialTheme.typography.labelSmall)
                Spacer(Modifier.height(4.dp))
                FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(0 to "0×", 1 to "1×", 2 to "2×", 3 to "3×+").forEach { (v, lbl) ->
                        SimChip(lbl, simTooMuch == v) { simTooMuch = v }
                    }
                }
                Spacer(Modifier.height(8.dp))
                Text("Top Tracks Rank", style = MaterialTheme.typography.labelSmall)
                Spacer(Modifier.height(4.dp))
                FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(0 to "None", 10 to "#10", 75 to "#75", 150 to "#150").forEach { (v, lbl) ->
                        SimChip(lbl, simTopRank == v) { simTopRank = v }
                    }
                }
                Spacer(Modifier.height(8.dp))
                Text("Artist in Too Much", style = MaterialTheme.typography.labelSmall)
                Spacer(Modifier.height(4.dp))
                FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(0 to "0", 3 to "3", 6 to "6", 10 to "10+").forEach { (v, lbl) ->
                        SimChip(lbl, simArtistCount == v) { simArtistCount = v }
                    }
                }
            }
        }

        // Global Modifier & Base Scale
        item {
            RxCard {
                RxSectionHeader("Base Scale & Modifier")
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Global Weight Modifier",
                    valueText = "${WeightCalculator.trimNum(settings.global.weightModifier)}×",
                    value = settings.global.weightModifier,
                    valueRange = 0f..3f,
                    subtitle = "Multiplies every penalty below. Higher removes more overplayed songs.",
                    onValueChange = { v ->
                        onUpdateSettings {
                            it.copy(global = it.global.copy(weightModifier = WeightCalculator.roundTenth(v)))
                        }
                    }
                )
                RxDivider()
                RxSliderRow(
                    title = "Base Weight",
                    valueText = WeightCalculator.trimNum(w.baseWeight),
                    value = w.baseWeight,
                    valueRange = 1f..20f,
                    onValueChange = { v -> updateW { it.copy(baseWeight = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Minimum Weight Clamp",
                    valueText = WeightCalculator.trimNum(w.minWeight),
                    value = w.minWeight,
                    valueRange = 0f..5f,
                    onValueChange = { v -> updateW { it.copy(minWeight = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Maximum Weight Clamp",
                    valueText = WeightCalculator.trimNum(w.maxWeight),
                    value = w.maxWeight,
                    valueRange = 5f..20f,
                    onValueChange = { v -> updateW { it.copy(maxWeight = WeightCalculator.roundTenth(v)) } }
                )
            }
        }

        // Songs I Hear Too Much Penalties
        item {
            RxCard {
                RxSectionHeader("Songs I Hear Too Much Penalties")
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Added Once (1×)",
                    valueText = "-${WeightCalculator.trimNum(w.tooMuchOncePenalty)}",
                    value = w.tooMuchOncePenalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(tooMuchOncePenalty = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Added Twice (2×)",
                    valueText = "-${WeightCalculator.trimNum(w.tooMuchTwicePenalty)}",
                    value = w.tooMuchTwicePenalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(tooMuchTwicePenalty = WeightCalculator.roundTenth(v)) } }
                )
                RxSliderRow(
                    title = "Added 3+ Times (3×+)",
                    valueText = "-${WeightCalculator.trimNum(w.tooMuchThreePlusPenalty)}",
                    value = w.tooMuchThreePlusPenalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(tooMuchThreePlusPenalty = WeightCalculator.roundTenth(v)) } }
                )
            }
        }

        // Top Tracks Penalties
        item {
            RxCard {
                RxSectionHeader("Top Tracks Rank Penalties")
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Tier 1 Rank Cutoff (Top N)",
                    valueText = "#1–${w.topTier1MaxRank}",
                    value = w.topTier1MaxRank.toFloat(),
                    valueRange = 10f..100f,
                    onValueChange = { v -> updateW { it.copy(topTier1MaxRank = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Tier 1 Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.topTier1Penalty)}",
                    value = w.topTier1Penalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(topTier1Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Tier 2 Rank Cutoff",
                    valueText = "#${w.topTier1MaxRank + 1}–${w.topTier2MaxRank}",
                    value = w.topTier2MaxRank.toFloat(),
                    valueRange = 50f..200f,
                    onValueChange = { v -> updateW { it.copy(topTier2MaxRank = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Tier 2 Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.topTier2Penalty)}",
                    value = w.topTier2Penalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(topTier2Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Tier 3 Rank Cutoff",
                    valueText = "#${w.topTier2MaxRank + 1}–${w.topTier3MaxRank}",
                    value = w.topTier3MaxRank.toFloat(),
                    valueRange = 100f..500f,
                    onValueChange = { v -> updateW { it.copy(topTier3MaxRank = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Tier 3 Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.topTier3Penalty)}",
                    value = w.topTier3Penalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(topTier3Penalty = WeightCalculator.roundTenth(v)) } }
                )
            }
        }

        // Artist Fatigue & Blacklist Thresholds
        item {
            RxCard {
                RxSectionHeader("Artist Fatigue & Blacklist")
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Tier 1 Artist Min Songs",
                    valueText = "${w.artistTooMuchTier1MinSongs}+",
                    value = w.artistTooMuchTier1MinSongs.toFloat(),
                    valueRange = 1f..10f,
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier1MinSongs = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Tier 1 Artist Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.artistTooMuchTier1Penalty)}",
                    value = w.artistTooMuchTier1Penalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier1Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Tier 2 Artist Min Songs",
                    valueText = "${w.artistTooMuchTier2MinSongs}+",
                    value = w.artistTooMuchTier2MinSongs.toFloat(),
                    valueRange = 2f..15f,
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier2MinSongs = v.roundToInt()) } }
                )
                RxSliderRow(
                    title = "Tier 2 Artist Penalty",
                    valueText = "-${WeightCalculator.trimNum(w.artistTooMuchTier2Penalty)}",
                    value = w.artistTooMuchTier2Penalty,
                    valueRange = 0f..10f,
                    onValueChange = { v -> updateW { it.copy(artistTooMuchTier2Penalty = WeightCalculator.roundTenth(v)) } }
                )
                RxDivider()
                RxSliderRow(
                    title = "Auto-Blacklist Min Songs",
                    valueText = "${w.artistBlacklistMinSongs}+",
                    value = w.artistBlacklistMinSongs.toFloat(),
                    valueRange = 3f..30f,
                    subtitle = "Artists at or above this count in Too Much are blocked from all RX playlists.",
                    onValueChange = { v -> updateW { it.copy(artistBlacklistMinSongs = v.roundToInt()) } }
                )
            }
        }

        item {
            RxSecondaryButton(
                text = "Reset Dosage to Default Formula",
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
            .clip(CircleShape)
            .background(if (selected) RxRedWash else RxSurface)
            .border(1.dp, if (selected) RxRedBright else RxBorder, CircleShape)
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
