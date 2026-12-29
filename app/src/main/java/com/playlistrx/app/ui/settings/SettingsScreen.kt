package com.playlistrx.app.ui.settings

import androidx.compose.animation.AnimatedVisibility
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
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.BuildConfig
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.TopTracksTimeRange
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.ui.components.RxBadgeTag
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxEditableChipList
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.RxSliderRow
import com.playlistrx.app.ui.components.RxToggleRow
import com.playlistrx.app.ui.components.formatRelativeTime
import com.playlistrx.app.ui.playlist.SourcePlaylistPickerDialog
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.updater.RemoteVersionInfo
import com.playlistrx.app.updater.UpdateCheckResult
import kotlin.math.roundToInt

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun SettingsScreen(
    settings: AppSettings,
    cache: AppCacheState,
    updateState: UpdateCheckResult,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onReapplyCovers: () -> Unit,
    onCheckUpdates: () -> Unit,
    onDownloadUpdate: (RemoteVersionInfo) -> Unit,
    onInstallReadyApk: () -> Unit,
    onExportJson: () -> String,
    onImportJson: (String) -> Boolean,
    onLogout: () -> Unit
) {
    var showSourcePicker by remember { mutableStateOf(false) }
    var showNamesSection by remember { mutableStateOf(false) }
    var showExportDialog by remember { mutableStateOf(false) }
    var showImportDialog by remember { mutableStateOf(false) }
    var importDraft by remember { mutableStateOf("") }
    var showLogoutConfirm by remember { mutableStateOf(false) }
    val clipboard = LocalClipboardManager.current
    val g = settings.global
    val u = settings.updates

    val strictnessLabel = when {
        g.weightModifier <= 0.05f -> "Off"
        g.weightModifier < 0.8f -> "Gentle"
        g.weightModifier <= 1.2f -> "Balanced"
        g.weightModifier <= 1.8f -> "Strict"
        else -> "Aggressive"
    }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        item {
            Column {
                Text("Settings", style = MaterialTheme.typography.headlineMedium)
                Spacer(Modifier.height(2.dp))
                Text(
                    "Default rules for all 3 [RX] playlists. You can override any rule inside an individual playlist.",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
                )
            }
        }

        // 1. Where Your Music Comes From
        item {
            RxCard {
                RxSectionHeader(
                    "1. Where Your Music Comes From",
                    "PlaylistRX only reads these playlists — it never edits them"
                )
                Spacer(Modifier.height(8.dp))
                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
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

        // 2. How Strictly Overplayed Songs Are Filtered
        item {
            RxCard {
                RxSectionHeader(
                    "2. How Strictly Songs Are Filtered",
                    "Controls how aggressively overplayed tracks are lowered in odds"
                )
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Overall Strictness",
                    valueText = "${WeightCalculator.trimNum(g.weightModifier)}× · $strictnessLabel",
                    value = g.weightModifier,
                    valueRange = 0f..3f,
                    subtitle = "Multiplies every penalty in the Weight tab. Higher = fewer songs you hear too often.",
                    onValueChange = { v ->
                        onUpdateSettings { it.copy(global = it.global.copy(weightModifier = WeightCalculator.roundTenth(v))) }
                    }
                )
                RxDivider()
                RxSliderRow(
                    title = "Most-Played Songs Checked",
                    valueText = "Top ${g.topTracksCount}",
                    value = g.topTracksCount.toFloat(),
                    valueRange = 0f..300f,
                    subtitle = "Checks your top N Spotify tracks and lowers their weight automatically (set 0 to turn off).",
                    onValueChange = { v ->
                        val snapped = (v / 25f).roundToInt() * 25
                        onUpdateSettings { it.copy(global = it.global.copy(topTracksCount = snapped)) }
                    }
                )
                Text("Listening History Window", style = MaterialTheme.typography.titleSmall)
                Spacer(Modifier.height(2.dp))
                Text(
                    "Which timeframe Spotify uses to determine your most-played tracks.",
                    style = MaterialTheme.typography.bodySmall
                )
                Spacer(Modifier.height(6.dp))
                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    TopTracksTimeRange.entries.forEach { range ->
                        val active = g.topTracksTimeRange == range
                        Box(
                            modifier = Modifier
                                .clip(RoundedCornerShape(6.dp))
                                .background(if (active) RxRedWash else RxCanvas)
                                .border(1.dp, if (active) RxRed else RxBorder, RoundedCornerShape(6.dp))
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
            }
        }

        // 3. Artist Filtering
        item {
            RxCard {
                RxSectionHeader(
                    "3. Artist Filtering",
                    "Automatically slow down or hide artists you hear too often"
                )
                Spacer(Modifier.height(6.dp))
                RxToggleRow(
                    title = "Lower Weight for Overplayed Artists",
                    subtitle = "When an artist has ${g.weighting.artistTooMuchTier1MinSongs}+ songs in Too Much, ALL of their songs get lower odds.",
                    checked = g.artistIHearTooMuchEnabled,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(global = it.global.copy(artistIHearTooMuchEnabled = c)) }
                    }
                )
                RxToggleRow(
                    title = "Auto-Hide Blacklisted Artists",
                    subtitle = "When an artist hits ${g.weighting.artistBlacklistMinSongs}+ songs in Too Much, skip them in every [RX] playlist.",
                    checked = g.artistBlacklistEnabled,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(global = it.global.copy(artistBlacklistEnabled = c)) }
                    }
                )
                RxDivider()
                RxEditableChipList(
                    title = "Manual Artist Blacklist",
                    subtitle = "Always exclude artists whose name matches any entry below (case-insensitive).",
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
            }
        }

        // 4. Title Filters & Playlist Appearance
        item {
            RxCard {
                RxSectionHeader(
                    "4. Title Filters & Appearance",
                    "Skip unwanted versions and customize how your [RX] playlists look"
                )
                Spacer(Modifier.height(6.dp))
                RxEditableChipList(
                    title = "Skip Titles Containing Words",
                    subtitle = "Used on [RX] Radio by default (optional on Master). Handy for skipping Live, Commentary, etc.",
                    items = g.excludedWords,
                    placeholder = "Word (e.g. Live)…",
                    onAdd = { w ->
                        onUpdateSettings {
                            it.copy(global = it.global.copy(excludedWords = (it.global.excludedWords + w).distinct()))
                        }
                    },
                    onRemove = { w ->
                        onUpdateSettings {
                            it.copy(global = it.global.copy(excludedWords = it.global.excludedWords - w))
                        }
                    }
                )
                RxDivider()
                RxToggleRow(
                    title = "Auto-Assign Cover Art",
                    subtitle = "Uploads the 3 matching parchment playlist covers to Spotify on every run.",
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

        // 5. GitHub Self-Updater
        item {
            RxCard(accentBorder = updateState is UpdateCheckResult.Available) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    RxSectionHeader(
                        "5. App Updates (GitHub)",
                        "Current: v${BuildConfig.VERSION_NAME} (${BuildConfig.VERSION_CODE})",
                        modifier = Modifier.weight(1f)
                    )
                    if (updateState is UpdateCheckResult.UpToDate) {
                        RxBadgeTag("UP TO DATE", fg = WeightHealthy, bg = WeightHealthyWash)
                    }
                }
                Spacer(Modifier.height(8.dp))
                RxToggleRow(
                    title = "Check for Updates Daily",
                    subtitle = "Last checked: ${formatRelativeTime(u.lastCheckedEpochMs)}",
                    checked = u.autoCheckDaily,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(updates = it.updates.copy(autoCheckDaily = c)) }
                    }
                )
                RxDivider()
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    Box(modifier = Modifier.weight(1f)) {
                        RxTextField("Owner", u.repoOwner) { v ->
                            onUpdateSettings { it.copy(updates = it.updates.copy(repoOwner = v)) }
                        }
                    }
                    Box(modifier = Modifier.weight(1f)) {
                        RxTextField("Repo", u.repoName) { v ->
                            onUpdateSettings { it.copy(updates = it.updates.copy(repoName = v)) }
                        }
                    }
                }
                Spacer(Modifier.height(8.dp))
                RxTextField("Branch (e.g. main or dev)", u.branch) { v ->
                    onUpdateSettings { it.copy(updates = it.updates.copy(branch = v)) }
                }
                Spacer(Modifier.height(12.dp))

                when (updateState) {
                    is UpdateCheckResult.Available -> {
                        Text(
                            text = "New version v${updateState.remote.versionName} ready!",
                            style = MaterialTheme.typography.titleSmall.copy(color = RxRedBright)
                        )
                        if (updateState.remote.releaseNotes.isNotBlank()) {
                            Text(updateState.remote.releaseNotes, style = MaterialTheme.typography.bodySmall)
                        }
                        Spacer(Modifier.height(8.dp))
                        RxPrimaryButton(
                            text = "Download & Install v${updateState.remote.versionName}",
                            onClick = { onDownloadUpdate(updateState.remote) },
                            modifier = Modifier.fillMaxWidth()
                        )
                    }
                    is UpdateCheckResult.Downloading -> {
                        Text(
                            "Downloading v${updateState.remote.versionName}… ${(updateState.progress * 100).toInt()}%",
                            style = MaterialTheme.typography.bodySmall
                        )
                        Spacer(Modifier.height(6.dp))
                        LinearProgressIndicator(
                            progress = { updateState.progress.coerceIn(0.02f, 1f) },
                            modifier = Modifier.fillMaxWidth().height(6.dp).clip(CircleShape),
                            color = RxRed,
                            trackColor = RxSurfaceElevated
                        )
                    }
                    is UpdateCheckResult.ReadyToInstall -> {
                        RxPrimaryButton(
                            text = "Install v${updateState.remote.versionName} APK",
                            onClick = onInstallReadyApk,
                            modifier = Modifier.fillMaxWidth()
                        )
                    }
                    is UpdateCheckResult.Error -> {
                        Text(
                            text = updateState.message,
                            style = MaterialTheme.typography.bodySmall.copy(color = WeightZero)
                        )
                        Spacer(Modifier.height(8.dp))
                        RxSecondaryButton(
                            text = "Retry Update Check",
                            onClick = onCheckUpdates,
                            modifier = Modifier.fillMaxWidth()
                        )
                    }
                    is UpdateCheckResult.Checking -> {
                        RxSecondaryButton(
                            text = "Checking GitHub…",
                            onClick = {},
                            enabled = false,
                            modifier = Modifier.fillMaxWidth()
                        )
                    }
                    else -> {
                        RxSecondaryButton(
                            text = "Check for Updates Now",
                            onClick = onCheckUpdates,
                            modifier = Modifier.fillMaxWidth()
                        )
                    }
                }
            }
        }

        // 6. Spotify Account & Config Backup
        item {
            RxCard {
                RxSectionHeader("6. Spotify Account & Backup")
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
private fun RxTextField(label: String, value: String, onValueChange: (String) -> Unit) {
    OutlinedTextField(
        value = value,
        onValueChange = onValueChange,
        label = { Text(label, fontSize = 12.sp) },
        singleLine = true,
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(8.dp),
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
