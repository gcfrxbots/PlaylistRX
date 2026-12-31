package com.playlistrx.app.ui.settings

import android.app.TimePickerDialog
import android.os.Build
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.runtime.DisposableEffect
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.compose.LocalLifecycleOwner
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.foundation.BorderStroke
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
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.ProcessingProgress
import com.playlistrx.app.domain.RunRecord
import com.playlistrx.app.domain.ScheduleFrequency
import com.playlistrx.app.domain.TopTracksTimeRange
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightingConfig
import com.playlistrx.app.ui.components.PaperContentEndPadding
import com.playlistrx.app.ui.components.PaperContentStartPadding
import com.playlistrx.app.ui.components.PaperSectionRule
import com.playlistrx.app.ui.components.PaperSignatureFooter
import com.playlistrx.app.ui.components.PaperStamp
import com.playlistrx.app.ui.components.PaperTearDivider
import com.playlistrx.app.ui.components.RxBadgeTag
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxEditableChipList
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxScrollingPaperSheet
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.RxSliderRow
import com.playlistrx.app.ui.components.RxToggleRow
import com.playlistrx.app.ui.components.UpdatesPanel
import com.playlistrx.app.ui.components.formatTimestamp
import com.playlistrx.app.ui.components.weightColors
import com.playlistrx.app.ui.playlist.SourcePlaylistPickerDialog
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxOnRed
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightModerateWash
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.ui.theme.WeightZeroWash
import com.playlistrx.app.updater.UpdateUiState
import com.playlistrx.app.worker.RefillScheduler
import java.time.LocalTime
import java.time.format.DateTimeFormatter
import kotlin.math.roundToInt

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun SettingsScreen(
    selectedSubTab: Int,
    onSelectSubTab: (Int) -> Unit,
    settings: AppSettings,
    cache: AppCacheState,
    processing: ProcessingProgress,
    updateState: UpdateUiState,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onRunNow: () -> Unit,
    onReapplyCovers: () -> Unit,
    onSelectUpdateBranch: (String) -> Unit,
    onCheckUpdates: () -> Unit,
    onToggleAutoCheck: (Boolean) -> Unit,
    onInstallUpdate: () -> Unit,
    onOpenUnknownSourcesSettings: () -> Unit,
    onExportJson: () -> String,
    onImportJson: (String) -> Boolean,
    onLaunchSetupWizard: () -> Unit,
    onLogout: () -> Unit
) {
    val context = LocalContext.current
    val clipboard = LocalClipboardManager.current
    var showSourcePicker by remember { mutableStateOf(false) }
    var showNamesSection by remember { mutableStateOf(false) }
    var showWeightsSection by remember { mutableStateOf(false) }
    var showExportDialog by remember { mutableStateOf(false) }
    var showImportDialog by remember { mutableStateOf(false) }
    var importDraft by remember { mutableStateOf("") }
    var showLogoutConfirm by remember { mutableStateOf(false) }

    var simTooMuch by remember { mutableIntStateOf(1) }
    var simTopRank by remember { mutableIntStateOf(0) }
    var simArtistCount by remember { mutableIntStateOf(0) }
    var simInUserPlaylists by remember { mutableStateOf(true) }

    val g = settings.global
    val w = g.weighting
    val mod = g.weightModifier
    val sch = settings.schedule

    val formattedTime = LocalTime.of(sch.hourOfDay.coerceIn(0, 23), sch.minuteOfHour.coerceIn(0, 59))
        .format(DateTimeFormatter.ofPattern("h:mm a"))

    val strictnessLabel = when {
        mod <= 0.05f -> "Off"
        mod < 0.8f -> "Gentle"
        mod <= 1.2f -> "Balanced"
        mod <= 1.8f -> "Strict"
        else -> "Aggressive"
    }

    val simResult = remember(
        simTooMuch, simTopRank, simArtistCount, simInUserPlaylists, w, mod,
        g.artistIHearTooMuchEnabled, g.artistBlacklistEnabled
    ) {
        WeightCalculator.simulate(
            tooMuchCount = simTooMuch,
            topRankOneBased = if (simTopRank == 0) null else simTopRank,
            artistTooMuchCount = simArtistCount,
            config = w,
            weightModifier = mod,
            artistTooMuchEnabled = g.artistIHearTooMuchEnabled,
            artistBlacklistEnabled = g.artistBlacklistEnabled,
            inUserPlaylists = simInUserPlaylists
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

    val globalListState = rememberLazyListState()
    val historyListState = rememberLazyListState()
    val appListState = rememberLazyListState()
    val activeListState = when (selectedSubTab) {
        0 -> globalListState
        1 -> historyListState
        else -> appListState
    }

    RxScrollingPaperSheet(listState = activeListState) {
        Column(modifier = Modifier.fillMaxSize()) {
            // Margin-safe pinned header + paper-slip sub-tab strip
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .background(RxCanvas.copy(alpha = 0.90f))
                    .padding(
                        start = PaperContentStartPadding,
                        end = PaperContentEndPadding,
                        top = 10.dp,
                        bottom = 4.dp
                    )
            ) {
                Text("Settings", style = MaterialTheme.typography.headlineMedium)
                Spacer(Modifier.height(2.dp))
                Text(
                    "Global defaults for every playlist, plus run history, updates, and account.",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
                )

                Spacer(Modifier.height(10.dp))

                // 3 sub-tab paper strip inside Settings
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(4.dp))
                        .background(RxSurfaceElevated.copy(alpha = 0.78f))
                        .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                        .padding(3.dp)
                ) {
                    listOf("Global Settings", "History & Logs", "App & Account").forEachIndexed { idx, label ->
                        val active = selectedSubTab == idx
                        Box(
                            modifier = Modifier
                                .weight(1f)
                                .clip(RoundedCornerShape(3.dp))
                                .background(if (active) RxRed else RxSurfaceElevated.copy(alpha = 0f))
                                .clickable { onSelectSubTab(idx) }
                                .padding(vertical = 8.dp),
                            contentAlignment = Alignment.Center
                        ) {
                            Text(
                                text = label,
                                fontFamily = RxMonoFont,
                                fontSize = 10.sp,
                                fontWeight = if (active) FontWeight.Bold else FontWeight.Medium,
                                color = if (active) RxOnRed else RxTextSecondary,
                                maxLines = 1
                            )
                        }
                    }
                }

                Spacer(Modifier.height(4.dp))
                PaperTearDivider(compact = true)
            }

            when (selectedSubTab) {
                0 -> {
                    // GLOBAL SETTINGS (Sources, Frequency, Weighting, Filtering, Appearance)
                    LazyColumn(
                        state = globalListState,
                        modifier = Modifier.fillMaxSize(),
                        contentPadding = PaddingValues(
                            start = PaperContentStartPadding,
                            end = PaperContentEndPadding,
                            top = 8.dp,
                            bottom = 18.dp
                        ),
                        verticalArrangement = Arrangement.spacedBy(12.dp)
                    ) {
                        // Sources & Dedup
                        item {
                            RxCard(accentBorder = true) {
                                RxSectionHeader(
                                    "Sources",
                                    "PlaylistRX only reads these playlists — it never edits them"
                                )
                                Spacer(Modifier.height(8.dp))
                                FlowRow(
                                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                                    verticalArrangement = Arrangement.spacedBy(6.dp)
                                ) {
                                    g.playlistsToInclude.forEach { name ->
                                        RxBadgeTag(name, fg = RxInk, bg = RxSurfaceElevated)
                                    }
                                }
                                Spacer(Modifier.height(10.dp))
                                RxSecondaryButton(
                                    text = "Pick Source Playlists",
                                    onClick = {
                                        onLoadPlaylists()
                                        showSourcePicker = true
                                    },
                                    modifier = Modifier.fillMaxWidth()
                                )
                                RxDivider()
                                RxToggleRow(
                                    title = "Remove Duplicate Songs",
                                    subtitle = "If the same song appears in multiple source playlists, count it only once.",
                                    checked = g.deduplicateByTitleAndArtist,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(global = it.global.copy(deduplicateByTitleAndArtist = c)) }
                                    }
                                )
                            }
                        }

                        // Run Frequency
                        item {
                            RxCard {
                                RxSectionHeader(
                                    "Run Frequency",
                                    "Next run: ${RefillScheduler.formatNextRunLabel(sch)}"
                                )
                                Spacer(Modifier.height(6.dp))
                                RxToggleRow(
                                    title = "Enable Automatic Runs",
                                    subtitle = "When off, playlists only update when you tap Run Now.",
                                    checked = sch.enabled,
                                    onCheckedChange = { c -> onUpdateSettings { it.copy(schedule = it.schedule.copy(enabled = c)) } }
                                )
                                RxDivider()
                                FlowRow(
                                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                                    verticalArrangement = Arrangement.spacedBy(6.dp)
                                ) {
                                    ScheduleFrequency.entries.forEach { freq ->
                                        val active = sch.frequency == freq
                                        Box(
                                            modifier = Modifier
                                                .clip(RoundedCornerShape(5.dp))
                                                .background(if (active) RxRedWash else RxCanvas)
                                                .border(1.dp, if (active) RxRed else RxBorder, RoundedCornerShape(5.dp))
                                                .clickable {
                                                    onUpdateSettings { it.copy(schedule = it.schedule.copy(frequency = freq)) }
                                                }
                                                .padding(horizontal = 10.dp, vertical = 6.dp)
                                        ) {
                                            Text(
                                                text = freq.label,
                                                fontFamily = RxMonoFont,
                                                fontSize = 10.sp,
                                                fontWeight = if (active) FontWeight.Bold else FontWeight.Normal,
                                                color = if (active) RxRedBright else RxTextSecondary
                                            )
                                        }
                                    }
                                }
                                Spacer(Modifier.height(10.dp))
                                if (sch.frequency == ScheduleFrequency.CUSTOM_HOURS) {
                                    RxSliderRow(
                                        title = "Interval (hours)",
                                        valueText = "Every ${sch.customIntervalHours}h",
                                        value = sch.customIntervalHours.toFloat(),
                                        valueRange = 2f..168f,
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(schedule = it.schedule.copy(customIntervalHours = v.roundToInt()))
                                            }
                                        }
                                    )
                                } else {
                                    Row(
                                        modifier = Modifier
                                            .fillMaxWidth()
                                            .clip(RoundedCornerShape(6.dp))
                                            .background(RxCanvas)
                                            .border(1.dp, RxBorder, RoundedCornerShape(6.dp))
                                            .clickable {
                                                TimePickerDialog(
                                                    context,
                                                    android.R.style.Theme_Material_Light_Dialog_Alert,
                                                    { _, h, m ->
                                                        onUpdateSettings {
                                                            it.copy(schedule = it.schedule.copy(hourOfDay = h, minuteOfHour = m))
                                                        }
                                                    },
                                                    sch.hourOfDay,
                                                    sch.minuteOfHour,
                                                    false
                                                ).show()
                                            }
                                            .padding(horizontal = 12.dp, vertical = 10.dp),
                                        verticalAlignment = Alignment.CenterVertically,
                                        horizontalArrangement = Arrangement.SpaceBetween
                                    ) {
                                        Column {
                                            Text("Preferred Run Time", style = MaterialTheme.typography.titleSmall)
                                            Text("Default is 3:00 AM daily", style = MaterialTheme.typography.bodySmall)
                                        }
                                        Text(
                                            text = formattedTime,
                                            fontFamily = RxMonoFont,
                                            fontSize = 14.sp,
                                            fontWeight = FontWeight.Bold,
                                            color = RxRedBright
                                        )
                                    }
                                }
                                RxDivider()
                                RxToggleRow(
                                    title = "Wi-Fi Only",
                                    checked = sch.requireUnmeteredNetwork,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(schedule = it.schedule.copy(requireUnmeteredNetwork = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Skip When Battery Is Low",
                                    checked = sch.requireBatteryNotLow,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(schedule = it.schedule.copy(requireBatteryNotLow = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Only While Charging",
                                    checked = sch.requireCharging,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(schedule = it.schedule.copy(requireCharging = c)) }
                                    }
                                )
                                RxDivider()
                                BackgroundReliabilitySection()
                            }
                        }

                        // Song Weights (with expandable detailed formula & live preview)
                        item {
                            val (simFg, simBg) = weightColors(simResult.finalWeight, simResult.isBlacklisted)
                            RxCard {
                                RxSectionHeader(
                                    "Song Weights & Strictness",
                                    "Every song starts at ${WeightCalculator.trimNum(w.baseWeight)} (100% chance)"
                                )
                                Spacer(Modifier.height(8.dp))
                                RxSliderRow(
                                    title = "Penalty Multiplier",
                                    valueText = "${WeightCalculator.trimNum(mod)}× · $strictnessLabel",
                                    value = mod,
                                    valueRange = 0f..3f,
                                    subtitle = "Scales every penalty below up or down. 1× = normal, 0× = turn all penalties off, 2× = double every penalty.",
                                    onValueChange = { v ->
                                        onUpdateSettings { it.copy(global = it.global.copy(weightModifier = WeightCalculator.roundTenth(v))) }
                                    }
                                )
                                val notInPct = if (w.baseWeight > 0f) {
                                    ((w.notInUserPlaylistsBaseWeight / w.baseWeight) * 100f).roundToInt().coerceIn(0, 100)
                                } else 100
                                RxSliderRow(
                                    title = "Starting Weight for Songs Not in Your Playlists",
                                    valueText = WeightCalculator.trimNum(w.notInUserPlaylistsBaseWeight),
                                    value = w.notInUserPlaylistsBaseWeight,
                                    valueRange = 0f..20f,
                                    subtitle = "Applies to songs that aren't saved in any of your personal Spotify playlists (like Radio picks). Starts at ${WeightCalculator.trimNum(w.notInUserPlaylistsBaseWeight)} ($notInPct% chance).",
                                    onValueChange = { v ->
                                        updateW { it.copy(notInUserPlaylistsBaseWeight = WeightCalculator.roundTenth(v)) }
                                    }
                                )
                                RxDivider()
                                // Live preview box
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clip(RoundedCornerShape(6.dp))
                                        .background(RxCanvas)
                                        .border(1.dp, RxBorder, RoundedCornerShape(6.dp))
                                        .padding(10.dp),
                                    verticalAlignment = Alignment.CenterVertically,
                                    horizontalArrangement = Arrangement.SpaceBetween
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = "WEIGHT PREVIEW",
                                            fontFamily = RxMonoFont,
                                            fontSize = 9.sp,
                                            fontWeight = FontWeight.Bold,
                                            color = RxRedBright
                                        )
                                        Text(
                                            text = if (simResult.isBlacklisted) "Hidden (blacklisted) · 0% chance"
                                            else "${(simResult.inclusionProbability * 100).roundToInt()}% chance in Master",
                                            style = MaterialTheme.typography.bodySmall.copy(color = RxInk)
                                        )
                                    }
                                    Box(
                                        modifier = Modifier
                                            .clip(RoundedCornerShape(6.dp))
                                            .background(simBg)
                                            .border(1.dp, simFg.copy(alpha = 0.6f), RoundedCornerShape(6.dp))
                                            .padding(horizontal = 12.dp, vertical = 6.dp)
                                    ) {
                                        Text(
                                            text = if (simResult.isBlacklisted) "BLK" else WeightCalculator.trimNum(simResult.finalWeight),
                                            fontFamily = RxMonoFont,
                                            fontSize = 18.sp,
                                            fontWeight = FontWeight.Bold,
                                            color = simFg
                                        )
                                    }
                                }
                                Spacer(Modifier.height(8.dp))
                                FlowRow(horizontalArrangement = Arrangement.spacedBy(6.dp), verticalArrangement = Arrangement.spacedBy(6.dp)) {
                                    SimChip("In My Playlists", simInUserPlaylists) { simInUserPlaylists = true }
                                    SimChip("Not in Playlists", !simInUserPlaylists) { simInUserPlaylists = false }
                                    listOf(0 to "TM 0×", 1 to "TM 1×", 2 to "TM 2×", 3 to "TM 3×+").forEach { (v, lbl) ->
                                        SimChip(lbl, simTooMuch == v) { simTooMuch = v }
                                    }
                                    listOf(0 to "No Rank", 10 to "#10", 75 to "#75", 150 to "#150").forEach { (v, lbl) ->
                                        SimChip(lbl, simTopRank == v) { simTopRank = v }
                                    }
                                    listOf(0 to "Art 0", 3 to "Art 3", 6 to "Art 6", 10 to "Art 10+").forEach { (v, lbl) ->
                                        SimChip(lbl, simArtistCount == v) { simArtistCount = v }
                                    }
                                }
                                RxDivider()
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clickable { showWeightsSection = !showWeightsSection }
                                        .padding(vertical = 4.dp),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Text("Customize All Penalties & Thresholds", style = MaterialTheme.typography.titleSmall)
                                    Text(
                                        text = if (showWeightsSection) "HIDE" else "EDIT",
                                        fontFamily = RxMonoFont,
                                        fontSize = 11.sp,
                                        fontWeight = FontWeight.Bold,
                                        color = RxRedBright
                                    )
                                }
                                AnimatedVisibility(visible = showWeightsSection) {
                                    Column(modifier = Modifier.padding(top = 8.dp)) {
                                        RxSliderRow("Starting Weight for Songs in Your Playlists", WeightCalculator.trimNum(w.baseWeight), w.baseWeight, 1f..20f, { v ->
                                            updateW { it.copy(baseWeight = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = "Default score before any penalties (10 out of 10 = 100% chance).")
                                        RxSliderRow("Minimum Possible Weight (Floor)", WeightCalculator.trimNum(w.minWeight), w.minWeight, 0f..5f, { v ->
                                            updateW { it.copy(minWeight = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = "No matter how many penalties hit a song, its weight won't drop below this.")
                                        RxSliderRow("Maximum Possible Weight (Cap)", WeightCalculator.trimNum(w.maxWeight), w.maxWeight, 5f..20f, { v ->
                                            updateW { it.copy(maxWeight = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = "Highest weight any song can have.")
                                        RxDivider()
                                        RxSliderRow("In Too Much Once (1×)", "-${WeightCalculator.trimNum(w.tooMuchOncePenalty)}", w.tooMuchOncePenalty, 0f..10f, { v ->
                                            updateW { it.copy(tooMuchOncePenalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.tooMuchOncePenalty))
                                        RxSliderRow("In Too Much Twice (2×)", "-${WeightCalculator.trimNum(w.tooMuchTwicePenalty)}", w.tooMuchTwicePenalty, 0f..10f, { v ->
                                            updateW { it.copy(tooMuchTwicePenalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.tooMuchTwicePenalty))
                                        RxSliderRow("In Too Much 3+ Times", "-${WeightCalculator.trimNum(w.tooMuchThreePlusPenalty)}", w.tooMuchThreePlusPenalty, 0f..10f, { v ->
                                            updateW { it.copy(tooMuchThreePlusPenalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.tooMuchThreePlusPenalty))
                                        RxDivider()
                                        RxSliderRow("Heavy Rotation Cutoff (Top Rank)", "#1–${w.topTier1MaxRank}", w.topTier1MaxRank.toFloat(), 10f..100f, { v ->
                                            updateW { it.copy(topTier1MaxRank = v.roundToInt()) }
                                        }, subtitle = "Your most-played tracks up to this rank get the strongest listening penalty.")
                                        RxSliderRow("Heavy Rotation Penalty", "-${WeightCalculator.trimNum(w.topTier1Penalty)}", w.topTier1Penalty, 0f..10f, { v ->
                                            updateW { it.copy(topTier1Penalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.topTier1Penalty))
                                        RxSliderRow("Medium Rotation Cutoff", "#${w.topTier1MaxRank + 1}–${w.topTier2MaxRank}", w.topTier2MaxRank.toFloat(), 50f..200f, { v ->
                                            updateW { it.copy(topTier2MaxRank = v.roundToInt()) }
                                        }, subtitle = "Tracks ranked just past Heavy Rotation get the medium penalty below.")
                                        RxSliderRow("Medium Rotation Penalty", "-${WeightCalculator.trimNum(w.topTier2Penalty)}", w.topTier2Penalty, 0f..10f, { v ->
                                            updateW { it.copy(topTier2Penalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.topTier2Penalty))
                                        RxSliderRow("Light Rotation Cutoff", "#${w.topTier2MaxRank + 1}–${w.topTier3MaxRank}", w.topTier3MaxRank.toFloat(), 100f..500f, { v ->
                                            updateW { it.copy(topTier3MaxRank = v.roundToInt()) }
                                        }, subtitle = "Tracks ranked between Medium and this number get the light penalty below.")
                                        RxSliderRow("Light Rotation Penalty", "-${WeightCalculator.trimNum(w.topTier3Penalty)}", w.topTier3Penalty, 0f..10f, { v ->
                                            updateW { it.copy(topTier3Penalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.topTier3Penalty))
                                        RxDivider()
                                        RxSliderRow("Overplayed Artist — Mild Penalty Starts At", "${w.artistTooMuchTier1MinSongs}+ songs", w.artistTooMuchTier1MinSongs.toFloat(), 1f..10f, { v ->
                                            updateW { it.copy(artistTooMuchTier1MinSongs = v.roundToInt()) }
                                        }, subtitle = "Once an artist has this many songs in Too Much, all of their songs lose weight.")
                                        RxSliderRow("Overplayed Artist — Mild Penalty", "-${WeightCalculator.trimNum(w.artistTooMuchTier1Penalty)}", w.artistTooMuchTier1Penalty, 0f..10f, { v ->
                                            updateW { it.copy(artistTooMuchTier1Penalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.artistTooMuchTier1Penalty))
                                        RxSliderRow("Overplayed Artist — Stronger Penalty Starts At", "${w.artistTooMuchTier2MinSongs}+ songs", w.artistTooMuchTier2MinSongs.toFloat(), 2f..15f, { v ->
                                            updateW { it.copy(artistTooMuchTier2MinSongs = v.roundToInt()) }
                                        }, subtitle = "Once an artist reaches this count in Too Much, the bigger penalty below kicks in.")
                                        RxSliderRow("Overplayed Artist — Stronger Penalty", "-${WeightCalculator.trimNum(w.artistTooMuchTier2Penalty)}", w.artistTooMuchTier2Penalty, 0f..10f, { v ->
                                            updateW { it.copy(artistTooMuchTier2Penalty = WeightCalculator.roundTenth(v)) }
                                        }, subtitle = impactHint(w.artistTooMuchTier2Penalty))
                                        RxSliderRow("Auto-Blacklist Artist After", "${w.artistBlacklistMinSongs}+ songs", w.artistBlacklistMinSongs.toFloat(), 3f..30f, { v ->
                                            updateW { it.copy(artistBlacklistMinSongs = v.roundToInt()) }
                                        }, subtitle = "When an artist hits this count in Too Much, every song by them is skipped completely.")
                                        Spacer(Modifier.height(6.dp))
                                        RxSecondaryButton(
                                            text = "Reset Weights to Defaults",
                                            onClick = {
                                                onUpdateSettings {
                                                    it.copy(global = it.global.copy(weightModifier = 1.0f, weighting = WeightingConfig()))
                                                }
                                            },
                                            modifier = Modifier.fillMaxWidth()
                                        )
                                    }
                                }
                            }
                        }

                        // Filtering (History + Artists + Titles + Covers)
                        item {
                            RxCard {
                                RxSectionHeader("Filtering & History")
                                Spacer(Modifier.height(6.dp))
                                RxSliderRow(
                                    title = "Most-Played Songs Checked",
                                    valueText = "Top ${g.topTracksCount}",
                                    value = g.topTracksCount.toFloat(),
                                    valueRange = 0f..300f,
                                    subtitle = "Checks your top N Spotify tracks and lowers their weight automatically.",
                                    onValueChange = { v ->
                                        val snapped = (v / 25f).roundToInt() * 25
                                        onUpdateSettings { it.copy(global = it.global.copy(topTracksCount = snapped)) }
                                    }
                                )
                                Text("Listening History Window", style = MaterialTheme.typography.titleSmall)
                                Spacer(Modifier.height(6.dp))
                                FlowRow(
                                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                                    verticalArrangement = Arrangement.spacedBy(6.dp)
                                ) {
                                    TopTracksTimeRange.entries.forEach { range ->
                                        val active = g.topTracksTimeRange == range
                                        Box(
                                            modifier = Modifier
                                                .clip(RoundedCornerShape(5.dp))
                                                .background(if (active) RxRedWash else RxCanvas)
                                                .border(1.dp, if (active) RxRed else RxBorder, RoundedCornerShape(5.dp))
                                                .clickable {
                                                    onUpdateSettings { it.copy(global = it.global.copy(topTracksTimeRange = range)) }
                                                }
                                                .padding(horizontal = 10.dp, vertical = 6.dp)
                                        ) {
                                            Text(
                                                text = range.label,
                                                fontFamily = RxMonoFont,
                                                fontSize = 10.sp,
                                                fontWeight = if (active) FontWeight.Bold else FontWeight.Normal,
                                                color = if (active) RxRedBright else RxTextSecondary
                                            )
                                        }
                                    }
                                }
                                RxDivider()
                                RxToggleRow(
                                    title = "Lower Weight for Overplayed Artists",
                                    subtitle = "When an artist has ${w.artistTooMuchTier1MinSongs}+ songs in Too Much, ALL of their songs get lower odds.",
                                    checked = g.artistIHearTooMuchEnabled,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(global = it.global.copy(artistIHearTooMuchEnabled = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Auto-Hide Blacklisted Artists",
                                    subtitle = "When an artist hits ${w.artistBlacklistMinSongs}+ songs in Too Much, skip them in every [RX] playlist.",
                                    checked = g.artistBlacklistEnabled,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(global = it.global.copy(artistBlacklistEnabled = c)) }
                                    }
                                )
                                RxDivider()
                                RxEditableChipList(
                                    title = "Manual Artist Blacklist",
                                    items = g.manualArtistBlacklist,
                                    placeholder = "Artist name…",
                                    onAdd = { a ->
                                        onUpdateSettings {
                                            it.copy(global = it.global.copy(manualArtistBlacklist = (it.global.manualArtistBlacklist + a).distinct()))
                                        }
                                    },
                                    onRemove = { a ->
                                        onUpdateSettings {
                                            it.copy(global = it.global.copy(manualArtistBlacklist = it.global.manualArtistBlacklist - a))
                                        }
                                    }
                                )
                                RxDivider()
                                RxEditableChipList(
                                    title = "Skip Titles Containing Words",
                                    subtitle = "Used on [RX] Radio by default (optional on Master).",
                                    items = g.excludedWords,
                                    placeholder = "Word (e.g. Live)…",
                                    onAdd = { word ->
                                        onUpdateSettings {
                                            it.copy(global = it.global.copy(excludedWords = (it.global.excludedWords + word).distinct()))
                                        }
                                    },
                                    onRemove = { word ->
                                        onUpdateSettings {
                                            it.copy(global = it.global.copy(excludedWords = it.global.excludedWords - word))
                                        }
                                    }
                                )
                                RxDivider()
                                RxToggleRow(
                                    title = "Auto-Assign Cover Art",
                                    subtitle = "Uploads the 3 parchment playlist covers to Spotify on every run.",
                                    checked = g.assignPlaylistCovers,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(global = it.global.copy(assignPlaylistCovers = c)) }
                                    }
                                )
                                RxDivider()
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clickable { showNamesSection = !showNamesSection }
                                        .padding(vertical = 4.dp),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text("Custom [RX] Playlist Names", style = MaterialTheme.typography.titleSmall)
                                        Text("Always keep the [RX] prefix for write safety.", style = MaterialTheme.typography.bodySmall)
                                    }
                                    Text(
                                        text = if (showNamesSection) "HIDE" else "EDIT",
                                        fontFamily = RxMonoFont,
                                        fontSize = 11.sp,
                                        fontWeight = FontWeight.Bold,
                                        color = RxRedBright
                                    )
                                }
                                AnimatedVisibility(visible = showNamesSection) {
                                    Column(modifier = Modifier.padding(top = 8.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                                        RxTextField("Master Playlist Name", g.masterPlaylistName) { v ->
                                            onUpdateSettings { it.copy(global = it.global.copy(masterPlaylistName = v)) }
                                        }
                                        RxTextField("Radio Playlist Name", g.radioPlaylistName) { v ->
                                            onUpdateSettings { it.copy(global = it.global.copy(radioPlaylistName = v)) }
                                        }
                                        RxTextField("Too Much Playlist Name", g.tooMuchPlaylistName) { v ->
                                            onUpdateSettings { it.copy(global = it.global.copy(tooMuchPlaylistName = v)) }
                                        }
                                    }
                                }
                            }
                        }

                        item {
                            PaperSignatureFooter(
                                label = "GLOBAL DEFAULTS",
                                formCode = "FORM PRX-03A"
                            )
                        }
                    }
                }
                1 -> {
                    // HISTORY & LOGS
                    LazyColumn(
                        state = historyListState,
                        modifier = Modifier.fillMaxSize(),
                        contentPadding = PaddingValues(
                            start = PaperContentStartPadding,
                            end = PaperContentEndPadding,
                            top = 8.dp,
                            bottom = 18.dp
                        ),
                        verticalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        item {
                            RxCard(accentBorder = true) {
                                Text(
                                    text = "℞  NEXT SCHEDULED RUN",
                                    fontFamily = RxMonoFont,
                                    fontSize = 10.sp,
                                    fontWeight = FontWeight.Bold,
                                    letterSpacing = 1.sp,
                                    color = RxRedBright
                                )
                                Spacer(Modifier.height(4.dp))
                                Text(
                                    text = RefillScheduler.formatNextRunLabel(sch),
                                    style = MaterialTheme.typography.headlineMedium
                                )
                                Spacer(Modifier.height(10.dp))
                                if (processing.isRunning) {
                                    val animatedProgress by animateFloatAsState(
                                        targetValue = processing.percent.coerceIn(0.02f, 1f),
                                        label = "settings_run_progress"
                                    )
                                    Row(
                                        modifier = Modifier.fillMaxWidth(),
                                        horizontalArrangement = Arrangement.SpaceBetween
                                    ) {
                                        Text(
                                            text = "${processing.stage} · ${processing.detail}",
                                            style = MaterialTheme.typography.bodySmall.copy(color = RxInk),
                                            modifier = Modifier.weight(1f).padding(end = 8.dp)
                                        )
                                        Text(
                                            text = "${(processing.percent * 100).toInt()}%",
                                            fontFamily = RxMonoFont,
                                            fontSize = 11.sp,
                                            fontWeight = FontWeight.Bold,
                                            color = RxRedBright
                                        )
                                    }
                                    Spacer(Modifier.height(6.dp))
                                    LinearProgressIndicator(
                                        progress = { animatedProgress },
                                        modifier = Modifier.fillMaxWidth().height(6.dp).clip(CircleShape),
                                        color = RxRed,
                                        trackColor = RxSurfaceElevated
                                    )
                                    Spacer(Modifier.height(10.dp))
                                }
                                RxPrimaryButton(
                                    text = if (processing.isRunning) "Running PlaylistRX…" else "Run Now",
                                    onClick = onRunNow,
                                    enabled = !processing.isRunning,
                                    modifier = Modifier.fillMaxWidth()
                                )
                            }
                        }

                        val activeLogs = if (processing.isRunning && processing.logs.isNotEmpty()) processing.logs else cache.lastLogLines
                        if (activeLogs.isNotEmpty()) {
                            item {
                                var copiedLog by remember { mutableStateOf(false) }
                                RxCard {
                                    RxSectionHeader(
                                        title = "Recent Run Log",
                                        subtitle = "${activeLogs.size} lines (showing latest ${minOf(activeLogs.size, 80)})",
                                        trailing = {
                                            RxBadgeTag(
                                                text = if (copiedLog) "COPIED" else "COPY LOG",
                                                fg = RxInk,
                                                bg = RxSurfaceElevated,
                                                modifier = Modifier.clickable {
                                                    clipboard.setText(AnnotatedString(activeLogs.joinToString("\n")))
                                                    copiedLog = true
                                                }
                                            )
                                        }
                                    )
                                    Spacer(Modifier.height(8.dp))
                                    Column(
                                        modifier = Modifier
                                            .fillMaxWidth()
                                            .clip(RoundedCornerShape(6.dp))
                                            .background(RxCanvas)
                                            .border(1.dp, RxBorder, RoundedCornerShape(6.dp))
                                            .padding(10.dp),
                                        verticalArrangement = Arrangement.spacedBy(3.dp)
                                    ) {
                                        activeLogs.takeLast(80).forEach { line ->
                                            Text(
                                                text = line,
                                                fontFamily = RxMonoFont,
                                                fontSize = 10.sp,
                                                color = RxTextSecondary
                                            )
                                        }
                                    }
                                }
                            }
                        }

                        item {
                            PaperSectionRule(
                                title = "Run History",
                                subtitle = "${cache.runHistory.size} recorded runs"
                            )
                        }
                        if (cache.runHistory.isEmpty()) {
                            item {
                                Column(modifier = Modifier.padding(vertical = 8.dp)) {
                                    Text("No runs yet", style = MaterialTheme.typography.titleSmall)
                                    Text(
                                        "Tap Run Now above to build your playlists for the first time.",
                                        style = MaterialTheme.typography.bodySmall
                                    )
                                }
                            }
                        } else {
                            items(cache.runHistory.size, key = { idx -> cache.runHistory[idx].id }) { idx ->
                                val record = cache.runHistory[idx]
                                RunHistoryLedgerRow(
                                    record = record,
                                    showDivider = idx < cache.runHistory.lastIndex
                                )
                            }
                        }
                        item {
                            PaperSignatureFooter(
                                label = "RUN LEDGER",
                                formCode = "FORM PRX-03B"
                            )
                        }
                    }
                }
                else -> {
                    // APP & ACCOUNT (Updates + Spotify Account + Backup)
                    LazyColumn(
                        state = appListState,
                        modifier = Modifier.fillMaxSize(),
                        contentPadding = PaddingValues(
                            start = PaperContentStartPadding,
                            end = PaperContentEndPadding,
                            top = 8.dp,
                            bottom = 18.dp
                        ),
                        verticalArrangement = Arrangement.spacedBy(12.dp)
                    ) {
                        item {
                            RxCard(accentBorder = updateState.updateAvailable && !updateState.isDowngrade) {
                                UpdatesPanel(
                                    state = updateState,
                                    onSelectBranch = onSelectUpdateBranch,
                                    onCheckNow = onCheckUpdates,
                                    onToggleAutoCheck = onToggleAutoCheck,
                                    onInstallUpdate = onInstallUpdate,
                                    onOpenUnknownSourcesSettings = onOpenUnknownSourcesSettings
                                )
                            }
                        }
                        item {
                            RxCard {
                                RxSectionHeader("Spotify Account & Backup")
                                Spacer(Modifier.height(8.dp))
                                Text(
                                    text = cache.userProfile?.let { "${it.displayName} (${it.id})" } ?: "Connected",
                                    style = MaterialTheme.typography.titleSmall
                                )
                                Spacer(Modifier.height(8.dp))
                                RxTextField("Spotify Client ID", settings.spotifyClientId) { v ->
                                    onUpdateSettings { it.copy(spotifyClientId = v) }
                                }
                                Spacer(Modifier.height(8.dp))
                                RxTextField("Redirect URI", settings.spotifyRedirectUri) { v ->
                                    onUpdateSettings { it.copy(spotifyRedirectUri = v) }
                                }
                                Spacer(Modifier.height(12.dp))
                                RxSecondaryButton(
                                    text = "Launch Initial Setup Wizard",
                                    onClick = onLaunchSetupWizard,
                                    modifier = Modifier.fillMaxWidth()
                                )
                                Spacer(Modifier.height(8.dp))
                                RxSecondaryButton(
                                    text = "Re-apply Cover Art to Spotify",
                                    onClick = onReapplyCovers,
                                    modifier = Modifier.fillMaxWidth()
                                )
                                Spacer(Modifier.height(8.dp))
                                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                                    RxSecondaryButton(
                                        text = "Export JSON",
                                        onClick = { showExportDialog = true },
                                        modifier = Modifier.weight(1f)
                                    )
                                    RxSecondaryButton(
                                        text = "Import JSON",
                                        onClick = { importDraft = ""; showImportDialog = true },
                                        modifier = Modifier.weight(1f)
                                    )
                                }
                                Spacer(Modifier.height(10.dp))
                                TextButton(
                                    onClick = { showLogoutConfirm = true },
                                    modifier = Modifier.fillMaxWidth()
                                ) {
                                    Text(
                                        text = "Disconnect Spotify Account",
                                        color = WeightZero,
                                        fontWeight = FontWeight.Bold
                                    )
                                }
                            }
                        }
                        item {
                            PaperSignatureFooter(
                                label = "ACCOUNT & UPDATES",
                                formCode = "FORM PRX-03C"
                            )
                        }
                    }
                }
            }
        }
    }

    if (showSourcePicker) {
        SourcePlaylistPickerDialog(
            available = availablePlaylists,
            selected = g.playlistsToInclude,
            loading = loadingPlaylists,
            onDismiss = { showSourcePicker = false },
            onSave = { picked ->
                onUpdateSettings { it.copy(global = it.global.copy(playlistsToInclude = picked)) }
                showSourcePicker = false
            }
        )
    }

    if (showExportDialog) {
        val exported = remember(settings) { onExportJson() }
        AlertDialog(
            onDismissRequest = { showExportDialog = false },
            containerColor = RxSurface,
            title = { Text("Export Settings JSON", color = RxInk) },
            text = {
                OutlinedTextField(
                    value = exported,
                    onValueChange = {},
                    readOnly = true,
                    modifier = Modifier.fillMaxWidth().height(220.dp),
                    textStyle = MaterialTheme.typography.bodySmall.copy(fontFamily = RxMonoFont, color = RxInk)
                )
            },
            confirmButton = {
                TextButton(onClick = {
                    clipboard.setText(AnnotatedString(exported))
                    showExportDialog = false
                }) {
                    Text("Copy JSON", color = RxRedBright, fontWeight = FontWeight.Bold)
                }
            },
            dismissButton = {
                TextButton(onClick = { showExportDialog = false }) {
                    Text("Close", color = RxTextSecondary)
                }
            }
        )
    }

    if (showImportDialog) {
        AlertDialog(
            onDismissRequest = { showImportDialog = false },
            containerColor = RxSurface,
            title = { Text("Import JSON / config.json", color = RxInk) },
            text = {
                OutlinedTextField(
                    value = importDraft,
                    onValueChange = { importDraft = it },
                    placeholder = { Text("Paste PlaylistRX JSON or Python config.json…", color = RxTextMuted, fontSize = 12.sp) },
                    modifier = Modifier.fillMaxWidth().height(220.dp),
                    textStyle = MaterialTheme.typography.bodySmall.copy(fontFamily = RxMonoFont, color = RxInk)
                )
            },
            confirmButton = {
                TextButton(onClick = {
                    if (onImportJson(importDraft)) showImportDialog = false
                }) {
                    Text("Import", color = RxRedBright, fontWeight = FontWeight.Bold)
                }
            },
            dismissButton = {
                TextButton(onClick = { showImportDialog = false }) {
                    Text("Cancel", color = RxTextSecondary)
                }
            }
        )
    }

    if (showLogoutConfirm) {
        AlertDialog(
            onDismissRequest = { showLogoutConfirm = false },
            containerColor = RxSurface,
            title = { Text("Disconnect Spotify?", color = RxInk) },
            text = {
                Text(
                    "Your encrypted tokens and cached playlist snapshots will be cleared from this device. Your Spotify playlists will NOT be touched.",
                    color = RxTextSecondary
                )
            },
            confirmButton = {
                TextButton(onClick = {
                    showLogoutConfirm = false
                    onLogout()
                }) {
                    Text("Disconnect", color = WeightZero, fontWeight = FontWeight.Bold)
                }
            },
            dismissButton = {
                TextButton(onClick = { showLogoutConfirm = false }) {
                    Text("Cancel", color = RxTextSecondary)
                }
            }
        )
    }
}

@Composable
private fun RunHistoryLedgerRow(record: RunRecord, showDivider: Boolean) {
    Column(modifier = Modifier.fillMaxWidth()) {
        Column(modifier = Modifier.padding(vertical = 8.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Text(
                    text = formatTimestamp(record.completedAtEpochMs),
                    style = MaterialTheme.typography.titleSmall
                )
                PaperStamp(
                    text = if (record.success) "OK · ${record.trigger.uppercase()}" else "FAILED",
                    color = if (record.success) WeightHealthy else WeightZero,
                    bgColor = (if (record.success) WeightHealthyWash else WeightZeroWash).copy(alpha = 0.72f),
                    rotationDeg = if (record.success) -1.5f else -3f
                )
            }
            Spacer(Modifier.height(4.dp))
            if (record.success) {
                val secs = ((record.completedAtEpochMs - record.startedAtEpochMs) / 1000L).coerceAtLeast(1L)
                Text(
                    text = "${record.masterCount} Master · ${record.radioCount} Radio · ${record.tooMuchCount} Too Much · ${record.apiCalls} API calls · ${secs}s",
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    color = RxTextSecondary
                )
            } else {
                Text(
                    text = record.errorMessage ?: "Unknown error",
                    style = MaterialTheme.typography.bodySmall.copy(color = WeightZero)
                )
            }
            if (record.warnings.isNotEmpty()) {
                Spacer(Modifier.height(3.dp))
                Text(
                    text = "${record.warnings.size} warning(s): ${record.warnings.first()}",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                )
            }
        }
        if (showDivider) {
            PaperTearDivider(compact = true)
        }
    }
}

@Composable
private fun SimChip(label: String, selected: Boolean, onClick: () -> Unit) {
    Box(
        modifier = Modifier
            .clip(RoundedCornerShape(5.dp))
            .background(if (selected) RxRedWash else RxSurface)
            .border(1.dp, if (selected) RxRed else RxBorder, RoundedCornerShape(5.dp))
            .clickable { onClick() }
            .padding(horizontal = 8.dp, vertical = 5.dp)
    ) {
        Text(
            text = label,
            fontFamily = RxMonoFont,
            fontSize = 10.sp,
            fontWeight = if (selected) FontWeight.Bold else FontWeight.Normal,
            color = if (selected) RxRedBright else RxTextSecondary
        )
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun BackgroundReliabilitySection() {
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current
    var batteryUnrestricted by remember { mutableStateOf(RefillScheduler.isIgnoringBatteryOptimizations(context)) }
    var exactAlarmAllowed by remember { mutableStateOf(RefillScheduler.canScheduleExactAlarms(context)) }

    DisposableEffect(lifecycleOwner) {
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                batteryUnrestricted = RefillScheduler.isIgnoringBatteryOptimizations(context)
                exactAlarmAllowed = RefillScheduler.canScheduleExactAlarms(context)
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose { lifecycleOwner.lifecycle.removeObserver(observer) }
    }

    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
        Text(
            text = "BACKGROUND RELIABILITY",
            fontFamily = RxMonoFont,
            fontSize = 10.sp,
            fontWeight = FontWeight.Bold,
            letterSpacing = 1.sp,
            color = RxRedBright
        )
        Text(
            text = if (RefillScheduler.isXiaomiOrHyperOs()) {
                "On HyperOS / Xiaomi: enable Autostart and set Battery saver to No restrictions so 3:00 AM runs aren't blocked."
            } else {
                "Allow unrestricted battery and exact alarms so scheduled 3:00 AM runs wake up reliably from Doze."
            },
            style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
        )
        FlowRow(
            horizontalArrangement = Arrangement.spacedBy(8.dp),
            verticalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            RxBadgeTag(
                text = if (batteryUnrestricted) "BATTERY: UNRESTRICTED" else "BATTERY: RESTRICTED",
                fg = if (batteryUnrestricted) WeightHealthy else WeightZero,
                bg = if (batteryUnrestricted) WeightHealthyWash else WeightZeroWash
            )
            RxBadgeTag(
                text = if (exactAlarmAllowed) "ALARM: EXACT" else "ALARM: APPROX",
                fg = if (exactAlarmAllowed) WeightHealthy else WeightModerate,
                bg = if (exactAlarmAllowed) WeightHealthyWash else WeightModerateWash
            )
        }
        if (!batteryUnrestricted) {
            RxSecondaryButton(
                text = "Allow Unrestricted Background",
                onClick = { RefillScheduler.openBatteryOptimizationSettings(context) },
                modifier = Modifier.fillMaxWidth()
            )
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && !exactAlarmAllowed) {
            RxSecondaryButton(
                text = "Allow Exact 3:00 AM Alarms",
                onClick = { RefillScheduler.openExactAlarmSettings(context) },
                modifier = Modifier.fillMaxWidth()
            )
        }
        RxSecondaryButton(
            text = if (RefillScheduler.isXiaomiOrHyperOs()) "Open HyperOS Autostart Settings" else "Open App Background Settings",
            onClick = { RefillScheduler.openOemAutostartSettings(context) },
            modifier = Modifier.fillMaxWidth()
        )
    }
}

@Composable
private fun RxTextField(label: String, value: String, onValueChange: (String) -> Unit) {
    OutlinedTextField(
        value = value,
        onValueChange = onValueChange,
        label = { Text(label, fontSize = 12.sp) },
        singleLine = true,
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(6.dp),
        colors = OutlinedTextFieldDefaults.colors(
            focusedBorderColor = RxBorderStrong,
            unfocusedBorderColor = RxBorder,
            focusedTextColor = RxInk,
            unfocusedTextColor = RxInk,
            cursorColor = RxRed,
            focusedContainerColor = RxCanvas,
            unfocusedContainerColor = RxCanvas,
            focusedLabelColor = RxRedBright,
            unfocusedLabelColor = RxTextMuted
        )
    )
}
