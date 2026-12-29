package com.playlistrx.app.ui.settings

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
import com.playlistrx.app.ui.components.RxBadgePill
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
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightOverdose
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
    var showExportDialog by remember { mutableStateOf(false) }
    var showImportDialog by remember { mutableStateOf(false) }
    var importDraft by remember { mutableStateOf("") }
    var showLogoutConfirm by remember { mutableStateOf(false) }
    val clipboard = LocalClipboardManager.current
    val g = settings.global
    val u = settings.updates

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        item {
            Column {
                Text("Global Settings", style = MaterialTheme.typography.headlineMedium)
                Spacer(Modifier.height(2.dp))
                Text(
                    "Default rules for all 3 [RX] playlists. Individual playlists can override these.",
                    style = MaterialTheme.typography.bodySmall
                )
            }
        }

        // Source Playlists
        item {
            RxCard {
                RxSectionHeader("Source Playlists", "Read-only inputs shuffled into [RX] Master")
                Spacer(Modifier.height(8.dp))
                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    g.playlistsToInclude.forEach { name ->
                        RxBadgePill(name, fg = RxCream, bg = RxSurfaceElevated)
                    }
                }
                Spacer(Modifier.height(10.dp))
                RxSecondaryButton(
                    text = "Pick Spotify Source Playlists",
                    onClick = {
                        onLoadPlaylists()
                        showSourcePicker = true
                    },
                    modifier = Modifier.fillMaxWidth()
                )
            }
        }

        // Global Filtering & Rules
        item {
            RxCard {
                RxSectionHeader("Global Filtering & Behavior")
                Spacer(Modifier.height(8.dp))
                RxSliderRow(
                    title = "Global Weight Modifier",
                    valueText = "${WeightCalculator.trimNum(g.weightModifier)}×",
                    value = g.weightModifier,
                    valueRange = 0f..3f,
                    onValueChange = { v ->
                        onUpdateSettings { it.copy(global = it.global.copy(weightModifier = WeightCalculator.roundTenth(v))) }
                    }
                )
                RxDivider()
                RxToggleRow(
                    title = "Artist I Hear Too Much",
                    subtitle = "Penalize all songs by artists with 3+ or 6+ tracks in Too Much.",
                    checked = g.artistIHearTooMuchEnabled,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(global = it.global.copy(artistIHearTooMuchEnabled = c)) }
                    }
                )
                RxToggleRow(
                    title = "Artist Auto-Blacklist",
                    subtitle = "Block artists reaching the blacklist threshold (${g.weighting.artistBlacklistMinSongs}+ songs).",
                    checked = g.artistBlacklistEnabled,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(global = it.global.copy(artistBlacklistEnabled = c)) }
                    }
                )
                RxToggleRow(
                    title = "Deduplicate by Title & Artist",
                    checked = g.deduplicateByTitleAndArtist,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(global = it.global.copy(deduplicateByTitleAndArtist = c)) }
                    }
                )
                RxToggleRow(
                    title = "Auto-Assign Cute Playlist Icons",
                    subtitle = "Upload the 3 handmade Pharmacy Rx covers to Spotify on each refill.",
                    checked = g.assignPlaylistCovers,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(global = it.global.copy(assignPlaylistCovers = c)) }
                    }
                )
                RxDivider()
                RxSliderRow(
                    title = "Top Tracks History Count",
                    valueText = "${g.topTracksCount}",
                    value = g.topTracksCount.toFloat(),
                    valueRange = 0f..300f,
                    onValueChange = { v ->
                        val snapped = (v / 25f).roundToInt() * 25
                        onUpdateSettings { it.copy(global = it.global.copy(topTracksCount = snapped)) }
                    }
                )
                Text("Top Tracks Time Range", style = MaterialTheme.typography.titleSmall)
                Spacer(Modifier.height(6.dp))
                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    TopTracksTimeRange.entries.forEach { range ->
                        val active = g.topTracksTimeRange == range
                        Box(
                            modifier = Modifier
                                .clip(CircleShape)
                                .background(if (active) RxRedWash else RxCanvas)
                                .border(1.dp, if (active) RxRedBright else RxBorder, CircleShape)
                                .clickable {
                                    onUpdateSettings { it.copy(global = it.global.copy(topTracksTimeRange = range)) }
                                }
                                .padding(horizontal = 10.dp, vertical = 6.dp)
                        ) {
                            Text(
                                text = range.label,
                                fontFamily = RxMonoFont,
                                fontSize = 10.sp,
                                color = if (active) RxRedBright else RxTextSecondary
                            )
                        }
                    }
                }
                RxDivider()
                RxEditableChipList(
                    title = "Global Manual Artist Blacklist",
                    subtitle = "Artists matching these names are always excluded from RX playlists.",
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
                    title = "Global Excluded Title Words",
                    subtitle = "Default filter for Radio (and optional for Master).",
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
            }
        }

        // Custom [RX] Playlist Names
        item {
            RxCard {
                RxSectionHeader("Managed Playlist Names", "Always prefixed with [RX] for write safety")
                Spacer(Modifier.height(8.dp))
                RxTextField("Master Playlist Name", g.masterPlaylistName) { v ->
                    onUpdateSettings { it.copy(global = it.global.copy(masterPlaylistName = v)) }
                }
                Spacer(Modifier.height(8.dp))
                RxTextField("Radio Playlist Name", g.radioPlaylistName) { v ->
                    onUpdateSettings { it.copy(global = it.global.copy(radioPlaylistName = v)) }
                }
                Spacer(Modifier.height(8.dp))
                RxTextField("Too Much Playlist Name", g.tooMuchPlaylistName) { v ->
                    onUpdateSettings { it.copy(global = it.global.copy(tooMuchPlaylistName = v)) }
                }
            }
        }

        // GitHub Self-Updater
        item {
            RxCard(accentBorder = updateState is UpdateCheckResult.Available) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    RxSectionHeader(
                        "App Updates (GitHub)",
                        "Current: v${BuildConfig.VERSION_NAME} (${BuildConfig.VERSION_CODE})",
                        modifier = Modifier.weight(1f)
                    )
                    if (updateState is UpdateCheckResult.UpToDate) {
                        RxBadgePill("UP TO DATE", fg = WeightHealthy, bg = WeightHealthyWash)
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
                RxTextField("Branch", u.branch) { v ->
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
                            color = RxRedBright,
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
                            style = MaterialTheme.typography.bodySmall.copy(color = WeightOverdose)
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

        // Spotify Account & Config Backup
        item {
            RxCard {
                RxSectionHeader("Spotify Account & Config")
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
                    text = "Re-apply Cute Cover Icons to Spotify",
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
                        color = WeightOverdose,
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
            containerColor = RxSurfaceElevated,
            title = { Text("Export Settings JSON", color = RxCream) },
            text = {
                OutlinedTextField(
                    value = exported,
                    onValueChange = {},
                    readOnly = true,
                    modifier = Modifier.fillMaxWidth().height(220.dp),
                    textStyle = MaterialTheme.typography.bodySmall.copy(fontFamily = RxMonoFont, color = RxCream)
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
            containerColor = RxSurfaceElevated,
            title = { Text("Import JSON / config.json", color = RxCream) },
            text = {
                OutlinedTextField(
                    value = importDraft,
                    onValueChange = { importDraft = it },
                    placeholder = { Text("Paste PlaylistRX JSON or Python config.json…", color = RxTextMuted, fontSize = 12.sp) },
                    modifier = Modifier.fillMaxWidth().height(220.dp),
                    textStyle = MaterialTheme.typography.bodySmall.copy(fontFamily = RxMonoFont, color = RxCream)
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
            containerColor = RxSurfaceElevated,
            title = { Text("Disconnect Spotify?", color = RxCream) },
            text = {
                Text(
                    "Your encrypted tokens and cached snapshots will be cleared from this device. Your Spotify playlists will NOT be touched.",
                    color = RxTextSecondary
                )
            },
            confirmButton = {
                TextButton(onClick = {
                    showLogoutConfirm = false
                    onLogout()
                }) {
                    Text("Disconnect", color = WeightOverdose, fontWeight = FontWeight.Bold)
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
        shape = RoundedCornerShape(12.dp),
        colors = OutlinedTextFieldDefaults.colors(
            focusedBorderColor = RxRedBright,
            unfocusedBorderColor = RxBorderStrong,
            focusedTextColor = RxCream,
            unfocusedTextColor = RxCream,
            cursorColor = RxRedBright,
            focusedContainerColor = RxCanvas,
            unfocusedContainerColor = RxCanvas,
            focusedLabelColor = RxRedBright,
            unfocusedLabelColor = RxTextMuted
        )
    )
}
