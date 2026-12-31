package com.playlistrx.app.ui.components

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.domain.TrackFilterConfig
import com.playlistrx.app.domain.TrackMetadata
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightModerateWash
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.ui.theme.WeightZeroWash
import kotlin.math.roundToInt

private val QUICK_GENRES = listOf(
    "Rock", "Pop", "Hip Hop", "Indie", "Metal",
    "Electronic", "R&B", "Country", "Jazz", "Alternative"
)

/**
 * Reusable prescription-paper editor for Genre, Release Year, and Intensity / BPM filters.
 * Used both in Global Settings and inside every playlist's Settings / overrides.
 */
@OptIn(ExperimentalLayoutApi::class)
@Composable
fun TrackFiltersEditor(
    filters: TrackFilterConfig,
    weightModifier: Float,
    baseWeight: Float,
    minWeight: Float,
    onChange: (TrackFilterConfig) -> Unit
) {
    fun filteredOutPct(basePenalty: Float): Int {
        val effBase = baseWeight.coerceIn(0f, WeightCalculator.MAX_WEIGHT)
        val after = (effBase - basePenalty * weightModifier).coerceIn(minWeight, WeightCalculator.MAX_WEIGHT)
        val keepPct = if (effBase > 0f) ((after / effBase) * 100f).roundToInt().coerceIn(0, 100) else 0
        return (100 - keepPct).coerceIn(0, 100)
    }

    var minYearDraft by remember(filters.minReleaseYear) {
        mutableStateOf(filters.minReleaseYear?.toString().orEmpty())
    }
    var maxYearDraft by remember(filters.maxReleaseYear) {
        mutableStateOf(filters.maxReleaseYear?.toString().orEmpty())
    }
    var minBpmDraft by remember(filters.minBpm) {
        mutableStateOf(filters.minBpm?.toString().orEmpty())
    }
    var maxBpmDraft by remember(filters.maxBpm) {
        mutableStateOf(filters.maxBpm?.toString().orEmpty())
    }

    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
        // 1. Genre Filter
        RxToggleRow(
            title = "Genre Filter",
            subtitle = "Matches Spotify artist genres (case-insensitive substring).",
            checked = filters.genreFilterEnabled,
            onCheckedChange = { onChange(filters.copy(genreFilterEnabled = it)) }
        )
        AnimatedVisibility(visible = filters.genreFilterEnabled) {
            Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Text("Quick-pick genres", style = MaterialTheme.typography.bodySmall)
                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                    verticalArrangement = Arrangement.spacedBy(6.dp)
                ) {
                    QUICK_GENRES.forEach { genre ->
                        val active = filters.allowedGenres.any { it.equals(genre, ignoreCase = true) }
                        Box(
                            modifier = Modifier
                                .clip(RoundedCornerShape(4.dp))
                                .background(if (active) RxRedWash else RxCanvas)
                                .border(1.dp, if (active) RxRed else RxBorder, RoundedCornerShape(4.dp))
                                .clickable {
                                    val updated = if (active) {
                                        filters.allowedGenres.filterNot { it.equals(genre, ignoreCase = true) }
                                    } else {
                                        (filters.allowedGenres + genre).distinct()
                                    }
                                    onChange(filters.copy(allowedGenres = updated))
                                }
                                .padding(horizontal = 8.dp, vertical = 5.dp)
                        ) {
                            Text(
                                text = genre,
                                fontFamily = RxMonoFont,
                                fontSize = 10.sp,
                                fontWeight = if (active) FontWeight.Bold else FontWeight.Normal,
                                color = if (active) RxRedBright else RxTextSecondary
                            )
                        }
                    }
                }
                RxEditableChipList(
                    title = "Allowed Genres",
                    items = filters.allowedGenres,
                    placeholder = "e.g. metal, synthwave…",
                    onAdd = { g ->
                        onChange(filters.copy(allowedGenres = (filters.allowedGenres + g).distinct()))
                    },
                    onRemove = { g ->
                        onChange(filters.copy(allowedGenres = filters.allowedGenres - g))
                    }
                )
                RxSliderRow(
                    title = "Outside genre penalty",
                    valueText = "-${WeightCalculator.trimNum(filters.genreOutsidePenalty)}",
                    value = filters.genreOutsidePenalty,
                    valueRange = 0f..10f,
                    subtitle = "Songs outside your allowed genres have a ${filteredOutPct(filters.genreOutsidePenalty)}% chance to be filtered out each run",
                    onValueChange = { v ->
                        onChange(filters.copy(genreOutsidePenalty = WeightCalculator.roundTenth(v)))
                    }
                )
            }
        }

        RxDivider()

        // 2. Release Year Filter
        RxToggleRow(
            title = "Release Year Filter",
            subtitle = "Keep songs released within a year range (e.g. 1970–1990).",
            checked = filters.yearFilterEnabled,
            onCheckedChange = { onChange(filters.copy(yearFilterEnabled = it)) }
        )
        AnimatedVisibility(visible = filters.yearFilterEnabled) {
            Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    OutlinedTextField(
                        value = minYearDraft,
                        onValueChange = { raw ->
                            val clean = raw.filter { it.isDigit() }.take(4)
                            minYearDraft = clean
                            val parsed = clean.toIntOrNull()?.takeIf { it in 1900..2100 }
                            onChange(filters.copy(minReleaseYear = if (clean.isEmpty()) null else parsed ?: filters.minReleaseYear))
                        },
                        label = { Text("From year", fontSize = 11.sp) },
                        placeholder = { Text("Any", fontSize = 12.sp) },
                        singleLine = true,
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        modifier = Modifier.weight(1f),
                        shape = RoundedCornerShape(6.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas,
                            focusedLabelColor = RxRedBright,
                            unfocusedLabelColor = RxTextMuted
                        )
                    )
                    OutlinedTextField(
                        value = maxYearDraft,
                        onValueChange = { raw ->
                            val clean = raw.filter { it.isDigit() }.take(4)
                            maxYearDraft = clean
                            val parsed = clean.toIntOrNull()?.takeIf { it in 1900..2100 }
                            onChange(filters.copy(maxReleaseYear = if (clean.isEmpty()) null else parsed ?: filters.maxReleaseYear))
                        },
                        label = { Text("To year", fontSize = 11.sp) },
                        placeholder = { Text("Any", fontSize = 12.sp) },
                        singleLine = true,
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        modifier = Modifier.weight(1f),
                        shape = RoundedCornerShape(6.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas,
                            focusedLabelColor = RxRedBright,
                            unfocusedLabelColor = RxTextMuted
                        )
                    )
                }
                RxSliderRow(
                    title = "Outside release year penalty",
                    valueText = "-${WeightCalculator.trimNum(filters.yearOutsidePenalty)}",
                    value = filters.yearOutsidePenalty,
                    valueRange = 0f..10f,
                    subtitle = "Songs outside ${filters.minReleaseYear ?: "any"}–${filters.maxReleaseYear ?: "any"} have a ${filteredOutPct(filters.yearOutsidePenalty)}% chance to be filtered out each run",
                    onValueChange = { v ->
                        onChange(filters.copy(yearOutsidePenalty = WeightCalculator.roundTenth(v)))
                    }
                )
            }
        }

        RxDivider()

        // 3. Intensity / BPM Filter (powered by ReccoBeats audio features)
        RxToggleRow(
            title = "Intensity & BPM Filter",
            subtitle = "Combines energy + tempo into a 0–100 intensity score (via ReccoBeats).",
            checked = filters.intensityFilterEnabled,
            onCheckedChange = { onChange(filters.copy(intensityFilterEnabled = it)) }
        )
        AnimatedVisibility(visible = filters.intensityFilterEnabled) {
            Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                RxSliderRow(
                    title = "Min Intensity",
                    valueText = "${filters.minIntensity}/100",
                    value = filters.minIntensity.toFloat(),
                    valueRange = 0f..100f,
                    subtitle = "0 = very chill · 100 = most intense",
                    onValueChange = { v ->
                        val next = v.roundToInt().coerceIn(0, filters.maxIntensity)
                        onChange(filters.copy(minIntensity = next))
                    }
                )
                RxSliderRow(
                    title = "Max Intensity",
                    valueText = "${filters.maxIntensity}/100",
                    value = filters.maxIntensity.toFloat(),
                    valueRange = 0f..100f,
                    subtitle = "Allows tracks from ${filters.minIntensity} to ${filters.maxIntensity} intensity.",
                    onValueChange = { v ->
                        val next = v.roundToInt().coerceIn(filters.minIntensity, 100)
                        onChange(filters.copy(maxIntensity = next))
                    }
                )
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    OutlinedTextField(
                        value = minBpmDraft,
                        onValueChange = { raw ->
                            val clean = raw.filter { it.isDigit() }.take(3)
                            minBpmDraft = clean
                            val parsed = clean.toIntOrNull()?.takeIf { it in 40..250 }
                            onChange(filters.copy(minBpm = if (clean.isEmpty()) null else parsed ?: filters.minBpm))
                        },
                        label = { Text("Min BPM", fontSize = 11.sp) },
                        placeholder = { Text("Any", fontSize = 12.sp) },
                        singleLine = true,
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        modifier = Modifier.weight(1f),
                        shape = RoundedCornerShape(6.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas,
                            focusedLabelColor = RxRedBright,
                            unfocusedLabelColor = RxTextMuted
                        )
                    )
                    OutlinedTextField(
                        value = maxBpmDraft,
                        onValueChange = { raw ->
                            val clean = raw.filter { it.isDigit() }.take(3)
                            maxBpmDraft = clean
                            val parsed = clean.toIntOrNull()?.takeIf { it in 40..250 }
                            onChange(filters.copy(maxBpm = if (clean.isEmpty()) null else parsed ?: filters.maxBpm))
                        },
                        label = { Text("Max BPM", fontSize = 11.sp) },
                        placeholder = { Text("Any", fontSize = 12.sp) },
                        singleLine = true,
                        keyboardOptions = KeyboardOptions(keyboardType = KeyboardType.Number),
                        modifier = Modifier.weight(1f),
                        shape = RoundedCornerShape(6.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas,
                            focusedLabelColor = RxRedBright,
                            unfocusedLabelColor = RxTextMuted
                        )
                    )
                }
                RxSliderRow(
                    title = "Outside intensity/BPM penalty",
                    valueText = "-${WeightCalculator.trimNum(filters.intensityOutsidePenalty)}",
                    value = filters.intensityOutsidePenalty,
                    valueRange = 0f..10f,
                    subtitle = "Songs outside your intensity/BPM range have a ${filteredOutPct(filters.intensityOutsidePenalty)}% chance to be filtered out each run",
                    onValueChange = { v ->
                        onChange(filters.copy(intensityOutsidePenalty = WeightCalculator.roundTenth(v)))
                    }
                )
            }
        }
    }
}

/**
 * Displays the track's actual values for every filter currently active on the selected playlist,
 * along with a PASS / OUTSIDE / NO DATA badge so the user can immediately see why a song was
 * kept or penalized.
 */
@Composable
fun ActiveFilterValuesSection(
    track: TrackMetadata,
    filters: TrackFilterConfig,
    modifier: Modifier = Modifier
) {
    if (!filters.hasAnyActiveFilter) return

    Column(
        modifier = modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(6.dp))
            .background(RxCanvas)
            .border(1.dp, RxBorder, RoundedCornerShape(6.dp))
            .padding(12.dp),
        verticalArrangement = Arrangement.spacedBy(8.dp)
    ) {
        Text(
            text = "ACTIVE FILTER CHECK",
            fontFamily = RxMonoFont,
            fontSize = 9.5.sp,
            fontWeight = FontWeight.Bold,
            letterSpacing = 1.sp,
            color = RxRedBright
        )

        var shownAny = false

        if (filters.hasActiveGenreFilter) {
            shownAny = true
            val allowedClean = filters.allowedGenres.map { it.trim() }.filter { it.isNotEmpty() }
            val hasData = track.artistGenres.isNotEmpty()
            val matched = hasData && track.artistGenres.any { g ->
                allowedClean.any { allowed -> g.contains(allowed, ignoreCase = true) }
            }
            val valueText = if (hasData) track.artistGenres.take(4).joinToString(", ") else "Unavailable"
            FilterCheckRow(
                label = "Genre",
                valueText = valueText,
                ruleText = "Allowed: ${allowedClean.joinToString(", ")}",
                status = when {
                    !hasData -> "NO DATA"
                    matched -> "PASS"
                    else -> "OUTSIDE"
                }
            )
        }

        if (filters.hasActiveYearFilter) {
            if (shownAny) RxDivider()
            shownAny = true
            val year = track.releaseYear
            val hasData = year != null
            val tooOld = year != null && filters.minReleaseYear != null && year < filters.minReleaseYear
            val tooNew = year != null && filters.maxReleaseYear != null && year > filters.maxReleaseYear
            val passed = hasData && !tooOld && !tooNew
            FilterCheckRow(
                label = "Release Year",
                valueText = year?.toString() ?: "Unavailable",
                ruleText = "Allowed: ${filters.minReleaseYear ?: "Any"}–${filters.maxReleaseYear ?: "Any"}",
                status = when {
                    !hasData -> "NO DATA"
                    passed -> "PASS"
                    else -> "OUTSIDE"
                }
            )
        }

        if (filters.intensityFilterEnabled) {
            if (shownAny) RxDivider()
            val hasIntensity = track.intensityScore != null
            val hasBpm = track.bpm != null
            val hasData = hasIntensity || hasBpm
            val intensityOutside = track.intensityScore != null &&
                (track.intensityScore < filters.minIntensity || track.intensityScore > filters.maxIntensity)
            val bpmOutside = track.bpm != null && (
                (filters.minBpm != null && track.bpm < filters.minBpm) ||
                    (filters.maxBpm != null && track.bpm > filters.maxBpm)
                )
            val valueParts = buildList {
                track.intensityScore?.let { score ->
                    val srcNote = track.intensitySource?.takeIf { it.isNotBlank() && it != "Audio" }
                    add(if (srcNote != null) "$score/100 ($srcNote)" else "$score/100")
                }
                track.bpm?.let { add("$it BPM") }
            }
            val bpmRule = if (filters.minBpm != null || filters.maxBpm != null) {
                " · ${filters.minBpm ?: "Any"}–${filters.maxBpm ?: "Any"} BPM"
            } else ""
            FilterCheckRow(
                label = "Intensity / BPM",
                valueText = if (valueParts.isNotEmpty()) valueParts.joinToString(" · ") else "Unavailable",
                ruleText = "Allowed: ${filters.minIntensity}–${filters.maxIntensity}/100$bpmRule",
                status = when {
                    !hasData -> "NO DATA"
                    intensityOutside || bpmOutside -> "OUTSIDE"
                    else -> "PASS"
                }
            )
        }
    }
}

@Composable
private fun FilterCheckRow(
    label: String,
    valueText: String,
    ruleText: String,
    status: String
) {
    val (fg, bg) = when (status) {
        "PASS" -> WeightHealthy to WeightHealthyWash
        "OUTSIDE" -> WeightZero to WeightZeroWash
        else -> WeightModerate to WeightModerateWash
    }
    Row(
        modifier = Modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Column(modifier = Modifier.weight(1f).padding(end = 8.dp)) {
            Text(
                text = "$label: $valueText",
                style = MaterialTheme.typography.titleSmall.copy(color = RxInk)
            )
            Text(
                text = ruleText,
                style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
            )
        }
        RxBadgeTag(text = status, fg = fg, bg = bg)
    }
}
