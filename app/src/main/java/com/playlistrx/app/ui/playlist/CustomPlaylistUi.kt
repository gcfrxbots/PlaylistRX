package com.playlistrx.app.ui.playlist

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Image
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
import androidx.compose.foundation.layout.aspectRatio
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.DropdownMenu
import androidx.compose.material3.DropdownMenuItem
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.ModalBottomSheet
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
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.CustomPlaylistConfig
import com.playlistrx.app.domain.CustomPlaylistPreset
import com.playlistrx.app.domain.CustomPlaylistPresets
import com.playlistrx.app.domain.GenreIntensityEstimator
import com.playlistrx.app.domain.GlobalSettings
import com.playlistrx.app.domain.PlaylistOverrideConfig
import com.playlistrx.app.domain.PlaylistSnapshot
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.TrackFilterConfig
import com.playlistrx.app.domain.TrackMetadata
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightEvaluation
import com.playlistrx.app.ui.components.ActiveFilterValuesSection
import com.playlistrx.app.ui.components.CustomCoverPreset
import com.playlistrx.app.ui.components.OverrideToggleHeader
import com.playlistrx.app.ui.components.PaperContentEndPadding
import com.playlistrx.app.ui.components.PaperContentStartPadding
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
import com.playlistrx.app.ui.components.TrackFiltersEditor
import com.playlistrx.app.ui.components.WeightBadge
import com.playlistrx.app.ui.components.customCoverDrawableRes
import com.playlistrx.app.ui.components.weightColors
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxIcons
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxOnRed
import com.playlistrx.app.ui.theme.RxPaperShadow
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.ui.theme.WeightZeroWash
import java.util.UUID
import kotlin.math.roundToInt

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun CustomPlaylistDirectoryEntry(
    indexLabel: String,
    custom: CustomPlaylistConfig,
    snapshot: PlaylistSnapshot?,
    showDivider: Boolean,
    onClick: () -> Unit
) {
    val name = custom.displayName()
    val trackCount = snapshot?.tracks?.size ?: 0
    val rejectedCount = snapshot?.visibleRejectedTracks?.size ?: 0
    val avgWeight = snapshot?.averageWeight ?: 0f
    val (wFg, wBg) = weightColors(if (trackCount > 0) avgWeight else 10f, false)
    val overridesCount = custom.overrides.activeOverrideCount +
        if (custom.playlistsToIncludeOverride != null) 1 else 0
    val summary = buildString {
        append("${custom.songsLimit} cap")
        if (custom.newMusicEnabled) append(" · + New Music")
        if (custom.similarArtistHopsEnabled) append(" · Hops ${custom.similarArtistHopsPercent}%")
    }

    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clickable { onClick() }
    ) {
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(vertical = 10.dp),
            verticalAlignment = Alignment.Top
        ) {
            Text(
                text = indexLabel,
                fontFamily = RxMonoFont,
                fontSize = 10.sp,
                fontWeight = FontWeight.Bold,
                color = RxTextMuted.copy(alpha = 0.72f),
                modifier = Modifier
                    .width(22.dp)
                    .padding(top = 4.dp)
            )
            Box(
                modifier = Modifier
                    .padding(end = 2.dp, bottom = 2.dp)
                    .drawBehind {
                        drawRect(
                            color = RxPaperShadow.copy(alpha = 0.8f),
                            topLeft = Offset(2.dp.toPx(), 2.dp.toPx()),
                            size = Size(size.width, size.height)
                        )
                    }
            ) {
                Image(
                    painter = painterResource(customCoverDrawableRes(custom.coverId)),
                    contentDescription = "$name cover art",
                    contentScale = ContentScale.Crop,
                    modifier = Modifier
                        .size(64.dp)
                        .clip(RoundedCornerShape(3.dp))
                        .border(1.dp, RxBorder, RoundedCornerShape(3.dp))
                )
            }
            Spacer(Modifier.width(12.dp))
            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = name,
                    style = MaterialTheme.typography.titleMedium,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis
                )

                Spacer(Modifier.height(6.dp))

                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                    verticalArrangement = Arrangement.spacedBy(6.dp)
                ) {
                    RxBadgeTag(text = "$trackCount SONGS", fg = RxInk, bg = RxSurfaceElevated)
                    if (trackCount > 0) {
                        RxBadgeTag(text = "AVG ${WeightCalculator.trimNum(avgWeight)}", fg = wFg, bg = wBg)
                    }
                    if (rejectedCount > 0) {
                        RxBadgeTag(text = "$rejectedCount REJ", fg = RxRedBright, bg = RxRedWash)
                    }
                    if (overridesCount > 0) {
                        PaperStamp(
                            text = "$overridesCount OVR",
                            color = RxRedBright,
                            bgColor = RxRedWash.copy(alpha = 0.7f),
                            rotationDeg = -2.5f,
                            modifier = Modifier.align(Alignment.CenterVertically)
                        )
                    }
                }

                Spacer(Modifier.height(5.dp))

                Text(
                    text = summary,
                    fontFamily = RxMonoFont,
                    fontSize = 10.sp,
                    color = RxTextMuted,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
            }
            Spacer(Modifier.width(4.dp))
            RxIcons.ChevronRight(
                color = RxTextMuted,
                size = 18.dp,
                modifier = Modifier.padding(top = 24.dp)
            )
        }
        if (showDivider) {
            PaperTearDivider(compact = true)
        }
    }
}

@Composable
fun CustomCoverPickerGrid(
    selectedCoverId: String,
    onSelect: (String) -> Unit
) {
    val presets = CustomCoverPreset.entries
    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
        presets.chunked(4).forEach { rowPresets ->
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                rowPresets.forEach { preset ->
                    val active = preset.coverId == selectedCoverId
                    Column(
                        modifier = Modifier
                            .weight(1f)
                            .clip(RoundedCornerShape(6.dp))
                            .border(
                                width = if (active) 2.dp else 1.dp,
                                color = if (active) RxRed else RxBorder,
                                shape = RoundedCornerShape(6.dp)
                            )
                            .background(if (active) RxRedWash.copy(alpha = 0.45f) else RxSurface)
                            .clickable { onSelect(preset.coverId) }
                            .padding(4.dp),
                        horizontalAlignment = Alignment.CenterHorizontally
                    ) {
                        Image(
                            painter = painterResource(preset.drawableRes),
                            contentDescription = preset.label,
                            contentScale = ContentScale.Crop,
                            modifier = Modifier
                                .fillMaxWidth()
                                .aspectRatio(1f)
                                .clip(RoundedCornerShape(4.dp))
                        )
                        Spacer(Modifier.height(3.dp))
                        Text(
                            text = preset.label,
                            fontFamily = RxMonoFont,
                            fontSize = 8.sp,
                            fontWeight = if (active) FontWeight.Bold else FontWeight.Normal,
                            color = if (active) RxRedBright else RxTextSecondary,
                            maxLines = 1,
                            textAlign = TextAlign.Center
                        )
                    }
                }
            }
        }
    }
}

@Composable
fun CreateCustomPlaylistDialog(
    onDismiss: () -> Unit,
    onCreate: (CustomPlaylistConfig) -> Unit
) {
    var selectedPreset by remember { mutableStateOf<CustomPlaylistPreset?>(null) }
    var presetMenuExpanded by remember { mutableStateOf(false) }
    var nameDraft by remember { mutableStateOf("") }
    var descDraft by remember { mutableStateOf("A custom shuffled playlist built by PlaylistRX") }
    var coverId by remember { mutableStateOf("custom_01") }
    var enableNewMusic by remember { mutableStateOf(false) }

    val previewName = GlobalSettings.ensureRxPrefix(
        nameDraft,
        selectedPreset?.defaultName ?: "[RX] Custom Mix"
    )

    Dialog(
        onDismissRequest = onDismiss,
        properties = DialogProperties(usePlatformDefaultWidth = false)
    ) {
        Surface(
            modifier = Modifier
                .fillMaxWidth(0.94f)
                .padding(vertical = 20.dp)
                .heightIn(max = 650.dp),
            shape = RoundedCornerShape(6.dp),
            color = RxCanvas,
            border = BorderStroke(1.5.dp, RxBorder)
        ) {
            Column(modifier = Modifier.fillMaxWidth()) {
                Box(modifier = Modifier.fillMaxWidth().height(3.dp).background(RxInk))
                Box(modifier = Modifier.fillMaxWidth().height(1.5.dp).background(RxRed))

                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .weight(1f, fill = false)
                        .verticalScroll(rememberScrollState())
                        .padding(horizontal = 16.dp, vertical = 14.dp),
                    verticalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    Text("Create New [RX] Playlist", style = MaterialTheme.typography.titleLarge)

                    // Presets Dropdown
                    Box(modifier = Modifier.fillMaxWidth()) {
                        Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            Text("Presets", style = MaterialTheme.typography.titleSmall)
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clip(RoundedCornerShape(6.dp))
                                    .background(RxSurface)
                                    .border(1.dp, if (presetMenuExpanded) RxBorderStrong else RxBorder, RoundedCornerShape(6.dp))
                                    .clickable { presetMenuExpanded = true }
                                    .padding(horizontal = 10.dp, vertical = 8.dp),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(10.dp)
                            ) {
                                val currentPreset = selectedPreset
                                if (currentPreset != null) {
                                    Image(
                                        painter = painterResource(customCoverDrawableRes(currentPreset.coverId)),
                                        contentDescription = currentPreset.label,
                                        contentScale = ContentScale.Crop,
                                        modifier = Modifier
                                            .size(32.dp)
                                            .clip(RoundedCornerShape(4.dp))
                                            .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                                    )
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = currentPreset.label,
                                            style = MaterialTheme.typography.bodyMedium,
                                            fontWeight = FontWeight.Bold,
                                            color = RxInk,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis
                                        )
                                        Text(
                                            text = currentPreset.summary,
                                            style = MaterialTheme.typography.bodySmall,
                                            color = RxTextSecondary,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis
                                        )
                                    }
                                } else {
                                    Box(
                                        modifier = Modifier
                                            .size(32.dp)
                                            .clip(RoundedCornerShape(4.dp))
                                            .background(RxCanvas)
                                            .border(1.dp, RxBorder, RoundedCornerShape(4.dp)),
                                        contentAlignment = Alignment.Center
                                    ) {
                                        Text(
                                            text = "+",
                                            fontFamily = RxMonoFont,
                                            fontSize = 15.sp,
                                            fontWeight = FontWeight.Bold,
                                            color = RxTextMuted
                                        )
                                    }
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = "Custom (Blank)",
                                            style = MaterialTheme.typography.bodyMedium,
                                            fontWeight = FontWeight.SemiBold,
                                            color = RxInk
                                        )
                                        Text(
                                            text = "Start from scratch with default settings",
                                            style = MaterialTheme.typography.bodySmall,
                                            color = RxTextSecondary,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis
                                        )
                                    }
                                }
                                Text(
                                    text = if (presetMenuExpanded) "▲" else "▼",
                                    fontFamily = RxMonoFont,
                                    fontSize = 10.sp,
                                    color = RxTextMuted
                                )
                            }
                        }

                        DropdownMenu(
                            expanded = presetMenuExpanded,
                            onDismissRequest = { presetMenuExpanded = false },
                            containerColor = RxCanvas,
                            border = BorderStroke(1.dp, RxBorderStrong),
                            modifier = Modifier
                                .fillMaxWidth(0.84f)
                                .heightIn(max = 360.dp)
                        ) {
                            DropdownMenuItem(
                                text = {
                                    Row(
                                        verticalAlignment = Alignment.CenterVertically,
                                        horizontalArrangement = Arrangement.spacedBy(10.dp)
                                    ) {
                                        Box(
                                            modifier = Modifier
                                                .size(32.dp)
                                                .clip(RoundedCornerShape(4.dp))
                                                .background(RxSurface)
                                                .border(1.dp, RxBorder, RoundedCornerShape(4.dp)),
                                            contentAlignment = Alignment.Center
                                        ) {
                                            Text(
                                                text = "+",
                                                fontFamily = RxMonoFont,
                                                fontSize = 15.sp,
                                                fontWeight = FontWeight.Bold,
                                                color = RxTextMuted
                                            )
                                        }
                                        Column {
                                            Text(
                                                text = "Custom (Blank)",
                                                style = MaterialTheme.typography.bodyMedium,
                                                fontWeight = if (selectedPreset == null) FontWeight.Bold else FontWeight.Normal,
                                                color = if (selectedPreset == null) RxRedBright else RxInk
                                            )
                                            Text(
                                                text = "Start from scratch with default settings",
                                                style = MaterialTheme.typography.bodySmall,
                                                color = RxTextSecondary,
                                                maxLines = 1,
                                                overflow = TextOverflow.Ellipsis
                                            )
                                        }
                                    }
                                },
                                onClick = {
                                    selectedPreset = null
                                    nameDraft = ""
                                    descDraft = "A custom shuffled playlist built by PlaylistRX"
                                    coverId = "custom_01"
                                    enableNewMusic = false
                                    presetMenuExpanded = false
                                }
                            )
                            CustomPlaylistPresets.ALL.forEach { preset ->
                                val isSelected = selectedPreset?.id == preset.id
                                DropdownMenuItem(
                                    text = {
                                        Row(
                                            verticalAlignment = Alignment.CenterVertically,
                                            horizontalArrangement = Arrangement.spacedBy(10.dp)
                                        ) {
                                            Image(
                                                painter = painterResource(customCoverDrawableRes(preset.coverId)),
                                                contentDescription = preset.label,
                                                contentScale = ContentScale.Crop,
                                                modifier = Modifier
                                                    .size(32.dp)
                                                    .clip(RoundedCornerShape(4.dp))
                                                    .border(
                                                        width = if (isSelected) 1.5.dp else 1.dp,
                                                        color = if (isSelected) RxRed else RxBorder,
                                                        shape = RoundedCornerShape(4.dp)
                                                    )
                                            )
                                            Column(modifier = Modifier.weight(1f)) {
                                                Text(
                                                    text = preset.label,
                                                    style = MaterialTheme.typography.bodyMedium,
                                                    fontWeight = if (isSelected) FontWeight.Bold else FontWeight.SemiBold,
                                                    color = if (isSelected) RxRedBright else RxInk,
                                                    maxLines = 1,
                                                    overflow = TextOverflow.Ellipsis
                                                )
                                                Text(
                                                    text = preset.summary,
                                                    style = MaterialTheme.typography.bodySmall,
                                                    color = RxTextSecondary,
                                                    maxLines = 1,
                                                    overflow = TextOverflow.Ellipsis
                                                )
                                            }
                                        }
                                    },
                                    onClick = {
                                        selectedPreset = preset
                                        nameDraft = preset.defaultName.removePrefix("[RX] ").trim()
                                        descDraft = preset.defaultDescription
                                        coverId = preset.coverId
                                        enableNewMusic = preset.newMusicEnabled
                                        presetMenuExpanded = false
                                    }
                                )
                            }
                        }
                    }

                    selectedPreset?.let { preset ->
                        Surface(
                            modifier = Modifier.fillMaxWidth(),
                            shape = RoundedCornerShape(6.dp),
                            color = RxSurface,
                            border = BorderStroke(1.dp, RxBorder)
                        ) {
                            Column(
                                modifier = Modifier.padding(horizontal = 10.dp, vertical = 8.dp),
                                verticalArrangement = Arrangement.spacedBy(2.dp)
                            ) {
                                Text(
                                    text = "PRESET CONFIG · ${preset.label.uppercase()}",
                                    fontFamily = RxMonoFont,
                                    fontSize = 10.sp,
                                    fontWeight = FontWeight.Bold,
                                    color = RxRedBright
                                )
                                Text(
                                    text = preset.summary,
                                    style = MaterialTheme.typography.bodySmall,
                                    color = RxInk
                                )
                                Text(
                                    text = "You can tweak any name, cover, filter, or weight setting after creating.",
                                    style = MaterialTheme.typography.bodySmall,
                                    fontSize = 10.sp,
                                    color = RxTextMuted
                                )
                            }
                        }
                    }

                    Text(
                        text = "Spotify name: $previewName",
                        fontFamily = RxMonoFont,
                        fontSize = 11.sp,
                        fontWeight = FontWeight.Bold,
                        color = RxRedBright
                    )

                    OutlinedTextField(
                        value = nameDraft,
                        onValueChange = { nameDraft = it },
                        label = { Text("Playlist Name", fontSize = 12.sp) },
                        placeholder = { Text("e.g. Workout, Late Night, 80s Rock", fontSize = 12.sp) },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        shape = RoundedCornerShape(6.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            focusedContainerColor = RxSurface,
                            unfocusedContainerColor = RxSurface
                        )
                    )

                    OutlinedTextField(
                        value = descDraft,
                        onValueChange = { descDraft = it },
                        label = { Text("Description", fontSize = 12.sp) },
                        maxLines = 2,
                        modifier = Modifier.fillMaxWidth(),
                        shape = RoundedCornerShape(6.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            focusedContainerColor = RxSurface,
                            unfocusedContainerColor = RxSurface
                        )
                    )

                    RxToggleRow(
                        title = "Enable New Music (Radio mode)",
                        subtitle = "Mix in top songs from random artists (with optional Similar Artist Hops).",
                        checked = enableNewMusic,
                        onCheckedChange = { enableNewMusic = it }
                    )

                    Text("Choose Cover Art (${CustomCoverPreset.entries.size} designs)", style = MaterialTheme.typography.titleSmall)
                    CustomCoverPickerGrid(
                        selectedCoverId = coverId,
                        onSelect = { coverId = it }
                    )
                }

                PaperTearDivider(compact = true, modifier = Modifier.padding(horizontal = 16.dp))

                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 16.dp, vertical = 12.dp),
                    horizontalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    RxSecondaryButton(
                        text = "Cancel",
                        onClick = onDismiss,
                        modifier = Modifier.weight(1f)
                    )
                    RxPrimaryButton(
                        text = "Create",
                        onClick = {
                            val preset = selectedPreset
                            val created = if (preset != null) {
                                preset.buildConfig(
                                    nameOverride = previewName,
                                    descriptionOverride = descDraft,
                                    coverIdOverride = coverId,
                                    newMusicEnabledOverride = enableNewMusic
                                )
                            } else {
                                CustomPlaylistConfig(
                                    id = UUID.randomUUID().toString().take(8),
                                    name = previewName,
                                    description = descDraft.trim().ifBlank { "A custom shuffled playlist built by PlaylistRX" },
                                    coverId = coverId,
                                    newMusicEnabled = enableNewMusic
                                )
                            }
                            onCreate(created)
                        },
                        modifier = Modifier.weight(1f)
                    )
                }
            }
        }
    }
}

@OptIn(ExperimentalMaterial3Api::class, ExperimentalLayoutApi::class)
@Composable
fun CustomPlaylistDetailView(
    custom: CustomPlaylistConfig,
    settings: AppSettings,
    cache: AppCacheState,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onBack: () -> Unit,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onRunNow: () -> Unit,
    onDelete: () -> Unit
) {
    var selectedTab by remember(custom.id) { mutableIntStateOf(0) } // 0 = Songs, 1 = Settings
    var query by remember(custom.id) { mutableStateOf("") }
    var showRejected by remember(custom.id) { mutableStateOf(false) }
    var showSourcePicker by remember { mutableStateOf(false) }
    var showDeleteConfirm by remember { mutableStateOf(false) }
    var detailSheet by remember { mutableStateOf<Triple<TrackMetadata, WeightEvaluation, String?>?>(null) }

    val snapshot = cache.snapshotForCustom(custom.id)
    val tracks = snapshot?.tracks.orEmpty()
    val rejected = snapshot?.visibleRejectedTracks.orEmpty()
    val effective = settings.resolveForCustom(custom)

    fun updateCustom(transform: (CustomPlaylistConfig) -> CustomPlaylistConfig) {
        onUpdateSettings { s ->
            s.copy(
                customPlaylists = s.customPlaylists.map { c ->
                    if (c.id == custom.id) transform(c) else c
                }
            )
        }
    }

    fun saveOverrides(newOvr: PlaylistOverrideConfig) {
        updateCustom { it.copy(overrides = newOvr) }
    }

    val songsListState = rememberLazyListState()
    val settingsListState = rememberLazyListState()

    RxScrollingPaperSheet(listState = if (selectedTab == 0) songsListState else settingsListState) {
        Column(modifier = Modifier.fillMaxSize()) {
            // Header
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(start = PaperContentStartPadding, end = PaperContentEndPadding, top = 10.dp, bottom = 6.dp)
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Box(
                        modifier = Modifier
                            .size(34.dp)
                            .clip(RoundedCornerShape(4.dp))
                            .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                            .background(RxSurface.copy(alpha = 0.7f))
                            .clickable { onBack() },
                        contentAlignment = Alignment.Center
                    ) {
                        RxIcons.BackArrow(color = RxInk, size = 18.dp)
                    }
                    Spacer(Modifier.width(10.dp))
                    Image(
                        painter = painterResource(customCoverDrawableRes(custom.coverId)),
                        contentDescription = custom.displayName(),
                        contentScale = ContentScale.Crop,
                        modifier = Modifier
                            .size(44.dp)
                            .clip(RoundedCornerShape(4.dp))
                            .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                    )
                    Spacer(Modifier.width(10.dp))
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = custom.displayName(),
                            style = MaterialTheme.typography.titleMedium.copy(fontWeight = FontWeight.Bold),
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                        Text(
                            text = custom.description,
                            style = MaterialTheme.typography.bodySmall,
                            maxLines = 2,
                            overflow = TextOverflow.Ellipsis
                        )
                    }
                }
                Spacer(Modifier.height(10.dp))
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(4.dp))
                        .background(RxSurfaceElevated.copy(alpha = 0.78f))
                        .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                        .padding(3.dp)
                ) {
                    listOf("Songs (${tracks.size})", "Settings").forEachIndexed { idx, label ->
                        val active = selectedTab == idx
                        Box(
                            modifier = Modifier
                                .weight(1f)
                                .clip(RoundedCornerShape(3.dp))
                                .background(if (active) RxRed else RxSurfaceElevated.copy(alpha = 0f))
                                .clickable { selectedTab = idx }
                                .padding(vertical = 8.dp),
                            contentAlignment = Alignment.Center
                        ) {
                            Text(
                                text = label,
                                fontFamily = RxMonoFont,
                                fontSize = 11.sp,
                                fontWeight = FontWeight.Bold,
                                color = if (active) RxOnRed else RxTextSecondary
                            )
                        }
                    }
                }
            }

            if (selectedTab == 0) {
                val q = query.trim()
                val filteredIncluded = tracks.filter {
                    q.isEmpty() || it.track.name.contains(q, true) || it.track.artistName.contains(q, true)
                }
                val filteredRejected = rejected.filter {
                    q.isEmpty() || it.track.name.contains(q, true) || it.track.artistName.contains(q, true) || it.reason.contains(q, true)
                }
                LazyColumn(
                    state = songsListState,
                    modifier = Modifier.fillMaxSize(),
                    contentPadding = PaddingValues(start = PaperContentStartPadding, end = PaperContentEndPadding, top = 8.dp, bottom = 18.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    item {
                        OutlinedTextField(
                            value = query,
                            onValueChange = { query = it },
                            placeholder = { Text("Search songs, artists, or rejections…", fontSize = 13.sp) },
                            singleLine = true,
                            modifier = Modifier.fillMaxWidth(),
                            shape = RoundedCornerShape(6.dp),
                            colors = OutlinedTextFieldDefaults.colors(
                                focusedBorderColor = RxBorderStrong,
                                unfocusedBorderColor = RxBorder,
                                focusedContainerColor = RxSurface.copy(alpha = 0.8f),
                                unfocusedContainerColor = RxSurface.copy(alpha = 0.6f)
                            )
                        )
                        Spacer(Modifier.height(6.dp))
                        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                            RxBadgeTag(
                                text = "INCLUDED (${filteredIncluded.size})",
                                fg = if (!showRejected) RxOnRed else RxInk,
                                bg = if (!showRejected) RxRed else RxSurface,
                                modifier = Modifier.clickable { showRejected = false }
                            )
                            RxBadgeTag(
                                text = "REJECTED (${filteredRejected.size})",
                                fg = if (showRejected) RxOnRed else RxInk,
                                bg = if (showRejected) RxRed else RxSurface,
                                modifier = Modifier.clickable { showRejected = true }
                            )
                        }
                    }

                    if (!showRejected) {
                        if (filteredIncluded.isEmpty()) {
                            item {
                                Text(
                                    text = if (tracks.isEmpty()) "No songs yet — tap Run Now to build ${custom.displayName()}." else "No matching songs.",
                                    style = MaterialTheme.typography.bodyMedium,
                                    modifier = Modifier.padding(vertical = 12.dp)
                                )
                                if (tracks.isEmpty()) {
                                    RxPrimaryButton("Run Now", onClick = onRunNow, modifier = Modifier.fillMaxWidth())
                                }
                            }
                        } else {
                            itemsIndexed(filteredIncluded) { idx, entry ->
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clickable { detailSheet = Triple(entry.track, entry.evaluation, null) }
                                        .padding(vertical = 6.dp),
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Text("${idx + 1}", fontFamily = RxMonoFont, fontSize = 10.sp, color = RxTextMuted, modifier = Modifier.width(26.dp))
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(entry.track.name, style = MaterialTheme.typography.titleSmall, maxLines = 1, overflow = TextOverflow.Ellipsis)
                                        Text(entry.track.artistName, style = MaterialTheme.typography.bodySmall, maxLines = 1, overflow = TextOverflow.Ellipsis)
                                    }
                                    WeightBadge(entry.evaluation)
                                }
                                PaperTearDivider(compact = true)
                            }
                        }
                    } else {
                        if (filteredRejected.isEmpty()) {
                            item {
                                Text("No rejected tracks recorded.", style = MaterialTheme.typography.bodyMedium, modifier = Modifier.padding(vertical = 12.dp))
                            }
                        } else {
                            itemsIndexed(filteredRejected) { _, rej ->
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .clickable { detailSheet = Triple(rej.track, rej.evaluation, rej.reason) }
                                        .padding(vertical = 6.dp),
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(rej.track.name, style = MaterialTheme.typography.titleSmall, maxLines = 1, overflow = TextOverflow.Ellipsis)
                                        Text("${rej.track.artistName} · ${rej.reason}", style = MaterialTheme.typography.bodySmall.copy(color = WeightZero), maxLines = 2, overflow = TextOverflow.Ellipsis)
                                    }
                                    Spacer(Modifier.width(6.dp))
                                    WeightBadge(rej.evaluation)
                                }
                                PaperTearDivider(compact = true)
                            }
                        }
                    }
                }
            } else {
                LazyColumn(
                    state = settingsListState,
                    modifier = Modifier.fillMaxSize(),
                    contentPadding = PaddingValues(start = PaperContentStartPadding, end = PaperContentEndPadding, top = 8.dp, bottom = 18.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp)
                ) {
                    item {
                        RxCard(accentBorder = true) {
                            RxSectionHeader("Custom Playlist Settings", custom.displayName())
                            Spacer(Modifier.height(8.dp))
                            OutlinedTextField(
                                value = custom.name,
                                onValueChange = { v -> updateCustom { it.copy(name = v) } },
                                label = { Text("Playlist Name ([RX] prefix auto-applied)", fontSize = 12.sp) },
                                singleLine = true,
                                modifier = Modifier.fillMaxWidth(),
                                shape = RoundedCornerShape(6.dp)
                            )
                            Spacer(Modifier.height(8.dp))
                            OutlinedTextField(
                                value = custom.description,
                                onValueChange = { v -> updateCustom { it.copy(description = v) } },
                                label = { Text("Spotify Description", fontSize = 12.sp) },
                                maxLines = 2,
                                modifier = Modifier.fillMaxWidth(),
                                shape = RoundedCornerShape(6.dp)
                            )
                            Spacer(Modifier.height(10.dp))
                            Text("Cover Art (${CustomCoverPreset.entries.size} designs)", style = MaterialTheme.typography.titleSmall)
                            Spacer(Modifier.height(6.dp))
                            CustomCoverPickerGrid(
                                selectedCoverId = custom.coverId,
                                onSelect = { id -> updateCustom { it.copy(coverId = id) } }
                            )
                            RxDivider()
                            RxSliderRow(
                                title = "Songs Cap (before New Music)",
                                valueText = "${custom.songsLimit}",
                                value = custom.songsLimit.toFloat(),
                                valueRange = 25f..2000f,
                                onValueChange = { v ->
                                    val snapped = (v / 25f).roundToInt() * 25
                                    updateCustom { it.copy(songsLimit = snapped.coerceAtLeast(25)) }
                                }
                            )
                            RxToggleRow(
                                title = "Shuffle Final Order",
                                checked = custom.shuffleTracks,
                                onCheckedChange = { c -> updateCustom { it.copy(shuffleTracks = c) } }
                            )
                            RxToggleRow(
                                title = "Skip Excluded Title Words",
                                checked = custom.applyExcludedWords,
                                onCheckedChange = { c -> updateCustom { it.copy(applyExcludedWords = c) } }
                            )
                            RxDivider()
                            val hasSrcOverride = custom.playlistsToIncludeOverride != null
                            OverrideToggleHeader(
                                label = "Source Playlists",
                                inheritedSummary = "${settings.global.playlistsToInclude.size} global playlists",
                                isOverridden = hasSrcOverride,
                                onToggleOverride = { on ->
                                    updateCustom {
                                        it.copy(playlistsToIncludeOverride = if (on) settings.global.playlistsToInclude else null)
                                    }
                                }
                            )
                            if (hasSrcOverride) {
                                Spacer(Modifier.height(6.dp))
                                Text(
                                    text = custom.playlistsToIncludeOverride.orEmpty().joinToString(", ").ifBlank { "None selected" },
                                    style = MaterialTheme.typography.bodySmall
                                )
                                Spacer(Modifier.height(6.dp))
                                RxSecondaryButton(
                                    text = "Pick Source Playlists",
                                    onClick = {
                                        onLoadPlaylists()
                                        showSourcePicker = true
                                    }
                                )
                            }
                        }
                    }

                    // New Music (Radio mode) + Similar Artist Hops
                    item {
                        RxCard {
                            RxSectionHeader("New Music (Radio Mode)", "Discover songs from familiar or similar artists")
                            Spacer(Modifier.height(6.dp))
                            RxToggleRow(
                                title = "Enable New Music",
                                subtitle = "Adds top songs from randomly selected artists into ${custom.displayName()}.",
                                checked = custom.newMusicEnabled,
                                onCheckedChange = { c -> updateCustom { it.copy(newMusicEnabled = c) } }
                            )
                            AnimatedVisibility(visible = custom.newMusicEnabled) {
                                Column {
                                    val estPool = custom.newMusicArtistCount * custom.newMusicSongsPerArtist
                                    Text(
                                        text = "Estimated pool: ~$estPool songs before filtering",
                                        fontFamily = RxMonoFont,
                                        fontSize = 11.sp,
                                        color = RxRedBright,
                                        fontWeight = FontWeight.Bold
                                    )
                                    RxSliderRow(
                                        title = "Seed Artists",
                                        valueText = "${custom.newMusicArtistCount}",
                                        value = custom.newMusicArtistCount.toFloat(),
                                        valueRange = 5f..150f,
                                        onValueChange = { v -> updateCustom { it.copy(newMusicArtistCount = v.roundToInt()) } }
                                    )
                                    RxSliderRow(
                                        title = "Songs per Artist",
                                        valueText = "${custom.newMusicSongsPerArtist}",
                                        value = custom.newMusicSongsPerArtist.toFloat(),
                                        valueRange = 1f..10f,
                                        steps = 8,
                                        onValueChange = { v -> updateCustom { it.copy(newMusicSongsPerArtist = v.roundToInt()) } }
                                    )
                                    RxToggleRow(
                                        title = "Filter New Music by Weight",
                                        checked = custom.newMusicApplyWeight,
                                        onCheckedChange = { c -> updateCustom { it.copy(newMusicApplyWeight = c) } }
                                    )
                                    RxToggleRow(
                                        title = "Skip Excluded Title Words",
                                        checked = custom.newMusicApplyExcludedWords,
                                        onCheckedChange = { c -> updateCustom { it.copy(newMusicApplyExcludedWords = c) } }
                                    )
                                    RxDivider()
                                    RxToggleRow(
                                        title = "Similar Artist Hops",
                                        subtitle = "Instead of only picking your source artists, swap a % of them for a similar artist (uses Spotify or Deezer).",
                                        checked = custom.similarArtistHopsEnabled,
                                        onCheckedChange = { c -> updateCustom { it.copy(similarArtistHopsEnabled = c) } }
                                    )
                                    AnimatedVisibility(visible = custom.similarArtistHopsEnabled) {
                                        RxSliderRow(
                                            title = "Similar Artist Hop %",
                                            valueText = "${custom.similarArtistHopsPercent}%",
                                            value = custom.similarArtistHopsPercent.toFloat(),
                                            valueRange = 0f..100f,
                                            subtitle = "${custom.similarArtistHopsPercent}% hopped to similar artists · ${100 - custom.similarArtistHopsPercent}% from your sources.",
                                            onValueChange = { v -> updateCustom { it.copy(similarArtistHopsPercent = v.roundToInt()) } }
                                        )
                                    }
                                }
                            }
                        }
                    }

                    // Content Filters Override
                    item {
                        val ovr = custom.overrides
                        RxCard {
                            RxSectionHeader("Content Filters & Weight Overrides", "Customize filters or weights for this playlist")
                            Spacer(Modifier.height(6.dp))
                            OverrideToggleHeader(
                                label = "Content Filters (Genre, Year, Intensity)",
                                inheritedSummary = if (settings.global.filters.hasAnyActiveFilter) "Global active" else "Off",
                                isOverridden = ovr.filtersOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(ovr.copy(filtersOverride = if (on) settings.global.filters else null))
                                }
                            )
                            ovr.filtersOverride?.let { f ->
                                Spacer(Modifier.height(6.dp))
                                TrackFiltersEditor(
                                    filters = f,
                                    weightModifier = effective.weightModifier,
                                    baseWeight = effective.weighting.baseWeight,
                                    minWeight = effective.weighting.minWeight,
                                    onChange = { next -> saveOverrides(ovr.copy(filtersOverride = next)) }
                                )
                            }
                            RxDivider()
                            OverrideToggleHeader(
                                label = "Weight Penalty Multiplier",
                                inheritedSummary = "${WeightCalculator.trimNum(settings.global.weightModifier)}×",
                                isOverridden = ovr.weightModifierOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(ovr.copy(weightModifierOverride = if (on) settings.global.weightModifier else null))
                                }
                            )
                            ovr.weightModifierOverride?.let { modOvr ->
                                RxSliderRow(
                                    title = "Custom Weight Penalty Multiplier",
                                    valueText = "${WeightCalculator.trimNum(modOvr)}×",
                                    value = modOvr,
                                    valueRange = 0f..3f,
                                    subtitle = "How aggressively songs are filtered out for this playlist. Setting to 2x makes songs twice as likely to be filtered out",
                                    onValueChange = { v -> saveOverrides(ovr.copy(weightModifierOverride = WeightCalculator.roundTenth(v))) }
                                )
                            }
                            RxDivider()
                            OverrideToggleHeader(
                                label = "Starting Weight for Songs Not in Your Playlists",
                                inheritedSummary = WeightCalculator.trimNum(settings.global.weighting.notInUserPlaylistsBaseWeight),
                                isOverridden = ovr.notInUserPlaylistsBaseWeightOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(ovr.copy(notInUserPlaylistsBaseWeightOverride = if (on) settings.global.weighting.notInUserPlaylistsBaseWeight else null))
                                }
                            )
                            ovr.notInUserPlaylistsBaseWeightOverride?.let { notInVal ->
                                RxSliderRow(
                                    title = "Custom Starting Weight (Not in Playlists)",
                                    valueText = WeightCalculator.trimNum(notInVal.coerceIn(0f, 10f)),
                                    value = notInVal.coerceIn(0f, 10f),
                                    valueRange = 0f..10f,
                                    onValueChange = { v -> saveOverrides(ovr.copy(notInUserPlaylistsBaseWeightOverride = WeightCalculator.roundTenth(v))) }
                                )
                            }
                        }
                    }

                    // Remove button
                    item {
                        RxSecondaryButton(
                            text = "Remove from PlaylistRX",
                            onClick = { showDeleteConfirm = true },
                            modifier = Modifier.fillMaxWidth()
                        )
                        PaperSignatureFooter(label = "CUSTOM [RX] PLAYLIST", formCode = "FORM PRX-03")
                    }
                }
            }
        }
    }

    detailSheet?.let { (track, eval, reason) ->
        ModalBottomSheet(onDismissRequest = { detailSheet = null }, containerColor = RxSurface, contentColor = RxInk) {
            val (fg, bg) = weightColors(eval.finalWeight, eval.isBlacklisted)
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .verticalScroll(rememberScrollState())
                    .padding(20.dp)
                    .padding(bottom = 24.dp),
                verticalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                Text(track.name, style = MaterialTheme.typography.titleLarge)
                Text(track.artistName, style = MaterialTheme.typography.bodyMedium)
                val metaParts = buildList {
                    track.releaseYear?.let { add("$it") }
                    val shownIntensity = track.intensityScore
                        ?: if (effective.filters.intensityFilterEnabled) GenreIntensityEstimator.computeGuaranteedIntensity(track) else null
                    shownIntensity?.let { add("Intensity $it/100") }
                    if (track.artistGenres.isNotEmpty()) add(track.artistGenres.take(3).joinToString(", "))
                }
                if (metaParts.isNotEmpty()) {
                    Text(metaParts.joinToString(" · "), fontFamily = RxMonoFont, fontSize = 10.sp, color = RxTextSecondary)
                }
                if (!reason.isNullOrBlank()) {
                    Box(modifier = Modifier.fillMaxWidth().clip(RoundedCornerShape(4.dp)).background(WeightZeroWash).border(1.dp, RxRed, RoundedCornerShape(4.dp)).padding(10.dp)) {
                        Text(reason, style = MaterialTheme.typography.bodySmall.copy(color = WeightZero))
                    }
                }
                if (effective.filters.hasAnyActiveFilter) {
                    ActiveFilterValuesSection(track = track, filters = effective.filters)
                }
                Box(modifier = Modifier.fillMaxWidth().clip(RoundedCornerShape(6.dp)).background(bg).border(1.dp, fg.copy(alpha = 0.6f), RoundedCornerShape(6.dp)).padding(12.dp)) {
                    Text("Weight: ${WeightCalculator.trimNum(eval.finalWeight)} (${(eval.inclusionProbability * 100).roundToInt()}% chance)", fontFamily = RxMonoFont, fontWeight = FontWeight.Bold, color = fg)
                }
                eval.breakdown.forEach { adj ->
                    Text("${adj.label}: ${WeightCalculator.trimNum(adj.delta)} — ${adj.detail}", style = MaterialTheme.typography.bodySmall)
                }
            }
        }
    }

    if (showSourcePicker) {
        SourcePlaylistPickerDialog(
            available = availablePlaylists,
            selected = custom.playlistsToIncludeOverride ?: settings.global.playlistsToInclude,
            loading = loadingPlaylists,
            onDismiss = { showSourcePicker = false },
            onSave = { picked ->
                updateCustom { it.copy(playlistsToIncludeOverride = picked) }
                showSourcePicker = false
            }
        )
    }

    if (showDeleteConfirm) {
        AlertDialog(
            onDismissRequest = { showDeleteConfirm = false },
            containerColor = RxCanvas,
            title = { Text("Remove ${custom.displayName()}?") },
            text = { Text("This removes the playlist from PlaylistRX. Your Spotify playlist itself will not be deleted.") },
            confirmButton = {
                TextButton(onClick = { showDeleteConfirm = false; onDelete() }) {
                    Text("Remove", color = RxRedBright, fontWeight = FontWeight.Bold)
                }
            },
            dismissButton = {
                TextButton(onClick = { showDeleteConfirm = false }) { Text("Cancel") }
            }
        )
    }
}
