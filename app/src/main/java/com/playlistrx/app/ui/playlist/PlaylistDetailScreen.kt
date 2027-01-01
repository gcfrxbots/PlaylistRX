package com.playlistrx.app.ui.playlist

import android.content.Intent
import android.net.Uri
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Image
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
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
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyListState
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Checkbox
import androidx.compose.material3.CheckboxDefaults
import androidx.compose.material3.CircularProgressIndicator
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
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import coil.compose.AsyncImage
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.ArtistFatigueEntry
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistOverrideConfig
import com.playlistrx.app.domain.PlaylistSnapshot
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.PlaylistTrackEntry
import com.playlistrx.app.domain.RejectedTrackEntry
import com.playlistrx.app.domain.TopTracksTimeRange
import com.playlistrx.app.domain.GenreIntensityEstimator
import com.playlistrx.app.domain.TrackFilterConfig
import com.playlistrx.app.domain.TrackMetadata
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightEvaluation
import com.playlistrx.app.ui.components.OverrideToggleHeader
import com.playlistrx.app.ui.components.PaperContentEndPadding
import com.playlistrx.app.ui.components.PaperContentStartPadding
import com.playlistrx.app.ui.components.PaperFormBox
import com.playlistrx.app.ui.components.PaperLetterhead
import com.playlistrx.app.ui.components.PaperSectionRule
import com.playlistrx.app.ui.components.PaperSignatureFooter
import com.playlistrx.app.ui.components.PaperStamp
import com.playlistrx.app.ui.components.PaperTearDivider
import com.playlistrx.app.ui.components.RxBadgeTag
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxEditableChipList
import com.playlistrx.app.ui.components.RxScrollingPaperSheet
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.ActiveFilterValuesSection
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxSliderRow
import com.playlistrx.app.ui.components.RxToggleRow
import com.playlistrx.app.ui.components.TrackFiltersEditor
import com.playlistrx.app.ui.components.WeightBadge
import com.playlistrx.app.ui.components.coverDrawableRes
import com.playlistrx.app.ui.components.formatRelativeTime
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
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightModerateWash
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.ui.theme.WeightZeroWash
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import kotlin.math.roundToInt

private enum class TrackSortMode(val label: String) {
    PLAYLIST_ORDER("Order"),
    LOWEST_WEIGHT("Lowest Wt"),
    HIGHEST_WEIGHT("Highest Wt")
}

private enum class SongFilterMode(val label: String) {
    INCLUDED("Included"),
    REJECTED("Rejected"),
    ALL("All")
}

private data class SheetSelection(
    val track: TrackMetadata,
    val evaluation: WeightEvaluation,
    val rejectionReason: String? = null,
    val rejectionCategoryLabel: String? = null
)

@OptIn(ExperimentalMaterial3Api::class, ExperimentalLayoutApi::class)
@Composable
fun PlaylistsScreen(
    selectedRole: ManagedPlaylistRole?,
    onSelectRole: (ManagedPlaylistRole?) -> Unit,
    selectedCustomId: String? = null,
    onSelectCustomId: (String?) -> Unit = {},
    settings: AppSettings,
    cache: AppCacheState,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onRunNow: () -> Unit
) {
    val selectedCustom = selectedCustomId?.let { cid ->
        settings.customPlaylists.firstOrNull { it.id == cid }
    }
    if (selectedCustom != null) {
        CustomPlaylistDetailView(
            custom = selectedCustom,
            settings = settings,
            cache = cache,
            availablePlaylists = availablePlaylists,
            loadingPlaylists = loadingPlaylists,
            onBack = { onSelectCustomId(null) },
            onUpdateSettings = onUpdateSettings,
            onLoadPlaylists = onLoadPlaylists,
            onRunNow = onRunNow,
            onDelete = {
                onSelectCustomId(null)
                onUpdateSettings { s ->
                    s.copy(customPlaylists = s.customPlaylists.filterNot { it.id == selectedCustom.id })
                }
            }
        )
    } else if (selectedRole == null) {
        PlaylistsListView(
            settings = settings,
            cache = cache,
            onOpenPlaylist = { role -> onSelectRole(role) },
            onOpenCustom = { id -> onSelectCustomId(id) },
            onCreateCustom = { newCustom ->
                onUpdateSettings { s -> s.copy(customPlaylists = s.customPlaylists + newCustom) }
                onSelectCustomId(newCustom.id)
            }
        )
    } else {
        PlaylistDetailView(
            selectedRole = selectedRole,
            onBack = { onSelectRole(null) },
            settings = settings,
            cache = cache,
            availablePlaylists = availablePlaylists,
            loadingPlaylists = loadingPlaylists,
            onUpdateSettings = onUpdateSettings,
            onLoadPlaylists = onLoadPlaylists,
            onRunNow = onRunNow
        )
    }
}

@Composable
private fun PlaylistsListView(
    settings: AppSettings,
    cache: AppCacheState,
    onOpenPlaylist: (ManagedPlaylistRole) -> Unit,
    onOpenCustom: (String) -> Unit,
    onCreateCustom: (com.playlistrx.app.domain.CustomPlaylistConfig) -> Unit
) {
    var showCreateDialog by remember { mutableStateOf(false) }
    val listState = rememberLazyListState()
    val roles = remember {
        listOf(
            ManagedPlaylistRole.MASTER,
            ManagedPlaylistRole.RADIO,
            ManagedPlaylistRole.TOO_MUCH
        )
    }
    val totalCount = roles.size + settings.customPlaylists.size

    RxScrollingPaperSheet(listState = listState) {
        LazyColumn(
            state = listState,
            modifier = Modifier.fillMaxSize(),
            contentPadding = PaddingValues(
                start = PaperContentStartPadding,
                end = PaperContentEndPadding,
                top = 12.dp,
                bottom = 18.dp
            ),
            verticalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            item {
                PaperLetterhead(
                    title = "Playlists",
                    subtitle = "Tap a playlist to view songs & settings",
                    stampCode = "$totalCount LISTS",
                    showMonogram = false
                )
                Spacer(Modifier.height(4.dp))
            }

            items(roles.size, key = { idx -> roles[idx].name }) { idx ->
                val role = roles[idx]
                PlaylistDirectoryEntry(
                    indexLabel = (idx + 1).toString().padStart(2, '0'),
                    role = role,
                    settings = settings,
                    snapshot = cache.snapshotFor(role),
                    showDivider = idx < roles.lastIndex || settings.customPlaylists.isNotEmpty(),
                    onClick = { onOpenPlaylist(role) }
                )
            }

            if (settings.customPlaylists.isNotEmpty()) {
                item {
                    Spacer(Modifier.height(4.dp))
                    Text(
                        text = "CUSTOM [RX] PLAYLISTS",
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        fontWeight = FontWeight.Bold,
                        letterSpacing = 1.sp,
                        color = RxRedBright
                    )
                }
                items(settings.customPlaylists.size, key = { idx -> "custom_${settings.customPlaylists[idx].id}" }) { idx ->
                    val custom = settings.customPlaylists[idx]
                    CustomPlaylistDirectoryEntry(
                        indexLabel = (roles.size + idx + 1).toString().padStart(2, '0'),
                        custom = custom,
                        snapshot = cache.snapshotForCustom(custom.id),
                        showDivider = idx < settings.customPlaylists.lastIndex,
                        onClick = { onOpenCustom(custom.id) }
                    )
                }
            }

            item {
                Spacer(Modifier.height(8.dp))
                RxPrimaryButton(
                    text = "+ Create New [RX] Playlist",
                    onClick = { showCreateDialog = true },
                    modifier = Modifier.fillMaxWidth()
                )
                PaperSignatureFooter(
                    label = "MANAGED [RX] PLAYLISTS",
                    formCode = "FORM PRX-02"
                )
            }
        }
    }

    if (showCreateDialog) {
        CreateCustomPlaylistDialog(
            onDismiss = { showCreateDialog = false },
            onCreate = { created ->
                showCreateDialog = false
                onCreateCustom(created)
            }
        )
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun PlaylistDirectoryEntry(
    indexLabel: String,
    role: ManagedPlaylistRole,
    settings: AppSettings,
    snapshot: PlaylistSnapshot?,
    showDivider: Boolean,
    onClick: () -> Unit
) {
    val playlistName = settings.global.playlistNameFor(role)
    val effective = settings.resolveFor(role)
    val overridesCount = when (role) {
        ManagedPlaylistRole.MASTER -> settings.master.overrides.activeOverrideCount +
            if (settings.master.playlistsToIncludeOverride != null) 1 else 0
        ManagedPlaylistRole.RADIO -> settings.radio.overrides.activeOverrideCount
        ManagedPlaylistRole.TOO_MUCH -> settings.tooMuch.overrides.activeOverrideCount
    }

    val summaryLine = when (role) {
        ManagedPlaylistRole.MASTER -> buildString {
            append("${settings.master.masterSongsLimit} cap")
            if (settings.master.includeRadioInMaster) append(" · + Radio")
            append(" · ${WeightCalculator.trimNum(effective.weightModifier)}× strict")
        }
        ManagedPlaylistRole.RADIO -> "${settings.radio.numberOfRadioArtists} artists × ${settings.radio.radioArtistSongs}"
        ManagedPlaylistRole.TOO_MUCH -> {
            val blCount = snapshot?.artistFatigue?.count { it.isBlacklisted } ?: 0
            "Read-only input · $blCount hidden artists"
        }
    }

    val trackCount = snapshot?.tracks?.size ?: 0
    val rejectedCount = snapshot?.visibleRejectedTracks?.size ?: 0
    val avgWeight = snapshot?.averageWeight ?: 0f
    val (wFg, wBg) = weightColors(if (trackCount > 0) avgWeight else 10f, false)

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
                    painter = painterResource(role.coverDrawableRes()),
                    contentDescription = "$playlistName cover art",
                    contentScale = ContentScale.Crop,
                    modifier = Modifier
                        .size(68.dp)
                        .clip(RoundedCornerShape(3.dp))
                        .border(1.dp, RxBorder, RoundedCornerShape(3.dp))
                )
            }

            Spacer(Modifier.width(12.dp))

            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = playlistName,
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
                    when {
                        role == ManagedPlaylistRole.TOO_MUCH -> PaperStamp(
                            text = "READ-ONLY",
                            color = WeightModerate,
                            bgColor = WeightModerateWash.copy(alpha = 0.72f),
                            rotationDeg = -2f,
                            modifier = Modifier.align(Alignment.CenterVertically)
                        )
                        overridesCount > 0 -> PaperStamp(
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
                    text = summaryLine,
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

@OptIn(ExperimentalMaterial3Api::class, ExperimentalLayoutApi::class)
@Composable
private fun PlaylistDetailView(
    selectedRole: ManagedPlaylistRole,
    onBack: () -> Unit,
    settings: AppSettings,
    cache: AppCacheState,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onRunNow: () -> Unit
) {
    val context = LocalContext.current
    var selectedTab by remember(selectedRole) { mutableIntStateOf(0) } // 0 = Songs, 1 = Settings
    var searchQuery by remember(selectedRole) { mutableStateOf("") }
    var sortMode by remember(selectedRole) { mutableStateOf(TrackSortMode.PLAYLIST_ORDER) }
    var filterMode by remember(selectedRole) { mutableStateOf(SongFilterMode.INCLUDED) }
    var sheetItem by remember { mutableStateOf<SheetSelection?>(null) }
    var showSourcePicker by remember { mutableStateOf(false) }

    val snapshot = cache.snapshotFor(selectedRole)
    val playlistName = settings.global.playlistNameFor(selectedRole)
    val tracks = snapshot?.tracks.orEmpty()
    val rejected = snapshot?.visibleRejectedTracks.orEmpty()

    val overrides = when (selectedRole) {
        ManagedPlaylistRole.MASTER -> settings.master.overrides
        ManagedPlaylistRole.RADIO -> settings.radio.overrides
        ManagedPlaylistRole.TOO_MUCH -> settings.tooMuch.overrides
    }
    val overrideCount = overrides.activeOverrideCount +
        if (selectedRole == ManagedPlaylistRole.MASTER && settings.master.playlistsToIncludeOverride != null) 1 else 0

    val filteredIncluded = remember(tracks, searchQuery, sortMode) {
        val q = searchQuery.trim()
        val base = if (q.isEmpty()) tracks else tracks.filter {
            it.track.name.contains(q, ignoreCase = true) ||
                it.track.artistName.contains(q, ignoreCase = true)
        }
        when (sortMode) {
            TrackSortMode.PLAYLIST_ORDER -> base
            TrackSortMode.LOWEST_WEIGHT -> base.sortedBy { it.evaluation.finalWeight }
            TrackSortMode.HIGHEST_WEIGHT -> base.sortedByDescending { it.evaluation.finalWeight }
        }
    }

    val filteredRejected = remember(rejected, searchQuery, sortMode) {
        val q = searchQuery.trim()
        val base = if (q.isEmpty()) rejected else rejected.filter {
            it.track.name.contains(q, ignoreCase = true) ||
                it.track.artistName.contains(q, ignoreCase = true) ||
                it.reason.contains(q, ignoreCase = true) ||
                it.category.label.contains(q, ignoreCase = true)
        }
        when (sortMode) {
            TrackSortMode.PLAYLIST_ORDER -> base
            TrackSortMode.LOWEST_WEIGHT -> base.sortedBy { it.evaluation.finalWeight }
            TrackSortMode.HIGHEST_WEIGHT -> base.sortedByDescending { it.evaluation.finalWeight }
        }
    }

    // Smart Search: when typing a search query on "Included", also surface matching rejected songs!
    val showIncludedSection = filterMode == SongFilterMode.INCLUDED || filterMode == SongFilterMode.ALL
    val showRejectedSection = filterMode == SongFilterMode.REJECTED ||
        filterMode == SongFilterMode.ALL ||
        (filterMode == SongFilterMode.INCLUDED && searchQuery.isNotBlank() && filteredRejected.isNotEmpty())

    val songsListState = remember(selectedRole) { LazyListState() }
    val settingsListState = remember(selectedRole) { LazyListState() }
    val activeListState = if (selectedTab == 0) songsListState else settingsListState

    RxScrollingPaperSheet(listState = activeListState) {
        Column(modifier = Modifier.fillMaxSize()) {
            // Top pinned back bar + playlist identity header (margin-safe)
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .background(RxCanvas.copy(alpha = 0.92f))
                    .padding(
                        start = PaperContentStartPadding,
                        end = PaperContentEndPadding,
                        top = 10.dp,
                        bottom = 6.dp
                    )
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Surface(
                        modifier = Modifier.clickable { onBack() },
                        shape = RoundedCornerShape(4.dp),
                        color = RxSurface.copy(alpha = 0.78f),
                        border = BorderStroke(1.dp, RxBorder)
                    ) {
                        Row(
                            modifier = Modifier.padding(horizontal = 9.dp, vertical = 5.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(5.dp)
                        ) {
                            RxIcons.BackArrow(color = RxInk, size = 14.dp)
                            Text(
                                text = "Playlists",
                                fontFamily = RxMonoFont,
                                fontSize = 11.sp,
                                fontWeight = FontWeight.Bold,
                                color = RxInk
                            )
                        }
                    }

                    snapshot?.playlistId?.let { pid ->
                        RxBadgeTag(
                            text = "OPEN IN SPOTIFY",
                            fg = RxInk,
                            bg = RxSurface,
                            modifier = Modifier.clickable {
                                runCatching {
                                    context.startActivity(
                                        Intent(Intent.ACTION_VIEW, Uri.parse("https://open.spotify.com/playlist/$pid"))
                                    )
                                }
                            }
                        )
                    }
                }

                Spacer(Modifier.height(10.dp))

                // Selected playlist identity header
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Box(
                        modifier = Modifier
                            .padding(end = 2.dp, bottom = 2.dp)
                            .drawBehind {
                                drawRect(
                                    color = RxPaperShadow.copy(alpha = 0.8f),
                                    topLeft = Offset(1.5.dp.toPx(), 1.5.dp.toPx()),
                                    size = Size(size.width, size.height)
                                )
                            }
                    ) {
                        Image(
                            painter = painterResource(selectedRole.coverDrawableRes()),
                            contentDescription = "$playlistName cover art",
                            contentScale = ContentScale.Crop,
                            modifier = Modifier
                                .size(44.dp)
                                .clip(RoundedCornerShape(3.dp))
                                .border(1.dp, RxBorder, RoundedCornerShape(3.dp))
                        )
                    }
                    Spacer(Modifier.width(10.dp))
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = playlistName,
                            style = MaterialTheme.typography.titleLarge.copy(fontSize = 18.sp),
                            maxLines = 2,
                            overflow = TextOverflow.Ellipsis
                        )
                        Spacer(Modifier.height(2.dp))
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Text(
                                text = buildString {
                                    append("Avg wt ${WeightCalculator.trimNum(snapshot?.averageWeight ?: 0f)}")
                                    if ((snapshot?.lastUpdatedEpochMs ?: 0L) > 0L) {
                                        append(" · Updated ${formatRelativeTime(snapshot!!.lastUpdatedEpochMs)}")
                                    }
                                },
                                style = MaterialTheme.typography.bodySmall,
                                modifier = Modifier.weight(1f, fill = false)
                            )
                            if (selectedRole == ManagedPlaylistRole.TOO_MUCH) {
                                Spacer(Modifier.width(8.dp))
                                PaperStamp(
                                    text = "READ-ONLY INPUT",
                                    color = WeightModerate,
                                    bgColor = WeightModerateWash.copy(alpha = 0.72f),
                                    rotationDeg = -2f
                                )
                            }
                        }
                    }
                }

                Spacer(Modifier.height(6.dp))

                Text(
                    text = selectedRole.playlistDescription,
                    style = MaterialTheme.typography.bodySmall.copy(
                        color = RxTextSecondary,
                        lineHeight = 16.sp
                    )
                )

                Spacer(Modifier.height(10.dp))

                // Segmented Songs / Settings Tabs
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(4.dp))
                        .background(RxSurfaceElevated.copy(alpha = 0.78f))
                        .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                        .padding(3.dp)
                ) {
                    val settingsLabel = "Settings"
                    listOf("Songs (${tracks.size})", settingsLabel).forEachIndexed { idx, label ->
                        val active = selectedTab == idx
                        Box(
                            modifier = Modifier
                                .weight(1f)
                                .clip(RoundedCornerShape(3.dp))
                                .background(if (active) RxRed else RxSurfaceElevated.copy(alpha = 0f))
                                .clickable { selectedTab = idx }
                                .padding(vertical = 7.dp),
                            contentAlignment = Alignment.Center
                        ) {
                            Text(
                                text = label,
                                style = MaterialTheme.typography.labelLarge.copy(
                                    fontSize = 12.sp,
                                    color = if (active) RxOnRed else RxTextSecondary
                                )
                            )
                        }
                    }
                }

                Spacer(Modifier.height(4.dp))
                PaperTearDivider(compact = true)
            }

            if (selectedTab == 0) {
                LazyColumn(
                    state = songsListState,
                    modifier = Modifier.fillMaxSize(),
                    contentPadding = PaddingValues(
                        start = PaperContentStartPadding,
                        end = PaperContentEndPadding,
                        top = 6.dp,
                        bottom = 18.dp
                    ),
                    verticalArrangement = Arrangement.spacedBy(2.dp)
                ) {
                    if (selectedRole == ManagedPlaylistRole.TOO_MUCH) {
                        item {
                            OverplayedArtistsCard(
                                fatigue = snapshot?.artistFatigue.orEmpty(),
                                manualBlacklist = settings.global.manualArtistBlacklist,
                                ignoredArtists = settings.global.ignoredOverplayedArtists,
                                onAddArtist = { raw ->
                                    val clean = raw.trim()
                                    if (clean.isNotEmpty()) {
                                        onUpdateSettings { s ->
                                            val updatedIgnored = s.global.ignoredOverplayedArtists.filterNot {
                                                it.equals(clean, ignoreCase = true)
                                            }
                                            val updatedManual = if (s.global.manualArtistBlacklist.any { it.equals(clean, ignoreCase = true) }) {
                                                s.global.manualArtistBlacklist
                                            } else {
                                                s.global.manualArtistBlacklist + clean
                                            }
                                            s.copy(
                                                global = s.global.copy(
                                                    manualArtistBlacklist = updatedManual,
                                                    ignoredOverplayedArtists = updatedIgnored
                                                )
                                            )
                                        }
                                    }
                                },
                                onRemoveArtist = { name, isManual ->
                                    onUpdateSettings { s ->
                                        val updatedManual = s.global.manualArtistBlacklist.filterNot {
                                            it.equals(name, ignoreCase = true)
                                        }
                                        val updatedIgnored = if (!isManual) {
                                            if (s.global.ignoredOverplayedArtists.any { it.equals(name, ignoreCase = true) }) {
                                                s.global.ignoredOverplayedArtists
                                            } else {
                                                s.global.ignoredOverplayedArtists + name
                                            }
                                        } else s.global.ignoredOverplayedArtists
                                        s.copy(
                                            global = s.global.copy(
                                                manualArtistBlacklist = updatedManual,
                                                ignoredOverplayedArtists = updatedIgnored
                                            )
                                        )
                                    }
                                }
                            )
                            Spacer(Modifier.height(8.dp))
                        }
                    }

                    // Search bar + filter + sort chips
                    item {
                        OutlinedTextField(
                            value = searchQuery,
                            onValueChange = { searchQuery = it },
                            placeholder = {
                                Text(
                                    "Search songs or why a song was rejected…",
                                    color = RxTextMuted,
                                    fontSize = 13.sp
                                )
                            },
                            leadingIcon = { RxIcons.SearchGlass(color = RxTextMuted, size = 16.dp) },
                            trailingIcon = {
                                if (searchQuery.isNotEmpty()) {
                                    Box(
                                        modifier = Modifier
                                            .clickable { searchQuery = "" }
                                            .padding(6.dp)
                                    ) {
                                        RxIcons.CloseX(color = RxTextMuted, size = 14.dp)
                                    }
                                }
                            },
                            singleLine = true,
                            modifier = Modifier.fillMaxWidth(),
                            shape = RoundedCornerShape(4.dp),
                            colors = OutlinedTextFieldDefaults.colors(
                                focusedBorderColor = RxBorderStrong,
                                unfocusedBorderColor = RxBorder,
                                focusedTextColor = RxInk,
                                unfocusedTextColor = RxInk,
                                cursorColor = RxRed,
                                focusedContainerColor = RxSurface.copy(alpha = 0.72f),
                                unfocusedContainerColor = RxSurface.copy(alpha = 0.56f)
                            )
                        )
                        Spacer(Modifier.height(8.dp))
                        if (selectedRole != ManagedPlaylistRole.TOO_MUCH) {
                            FlowRow(
                                horizontalArrangement = Arrangement.spacedBy(6.dp),
                                verticalArrangement = Arrangement.spacedBy(6.dp)
                            ) {
                                SongFilterMode.entries.forEach { mode ->
                                    val count = when (mode) {
                                        SongFilterMode.INCLUDED -> tracks.size
                                        SongFilterMode.REJECTED -> rejected.size
                                        SongFilterMode.ALL -> tracks.size + rejected.size
                                    }
                                    val active = filterMode == mode
                                    Box(
                                        modifier = Modifier
                                            .clip(RoundedCornerShape(3.dp))
                                            .background(if (active) RxRedWash.copy(alpha = 0.85f) else RxSurface.copy(alpha = 0.55f))
                                            .border(1.dp, if (active) RxRed else RxBorder, RoundedCornerShape(3.dp))
                                            .clickable { filterMode = mode }
                                            .padding(horizontal = 9.dp, vertical = 4.dp)
                                    ) {
                                        Text(
                                            text = "${mode.label} ($count)",
                                            fontFamily = RxMonoFont,
                                            fontSize = 10.sp,
                                            fontWeight = if (active) FontWeight.Bold else FontWeight.Normal,
                                            color = if (active) RxRedBright else RxTextSecondary
                                        )
                                    }
                                }
                            }
                            Spacer(Modifier.height(6.dp))
                        }
                        FlowRow(horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                            TrackSortMode.entries.forEach { mode ->
                                val selected = sortMode == mode
                                Box(
                                    modifier = Modifier
                                        .clip(RoundedCornerShape(3.dp))
                                        .background(if (selected) RxRed else RxSurface.copy(alpha = 0.55f))
                                        .border(1.dp, if (selected) RxRed else RxBorder, RoundedCornerShape(3.dp))
                                        .clickable { sortMode = mode }
                                        .padding(horizontal = 9.dp, vertical = 4.dp)
                                ) {
                                    Text(
                                        text = mode.label,
                                        fontFamily = RxMonoFont,
                                        fontSize = 10.sp,
                                        fontWeight = if (selected) FontWeight.Bold else FontWeight.Normal,
                                        color = if (selected) RxOnRed else RxTextSecondary
                                    )
                                }
                            }
                        }
                        Spacer(Modifier.height(8.dp))
                        // Ledger column headers sitting directly on the ruled sheet
                        if (showIncludedSection && filteredIncluded.isNotEmpty()) {
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .padding(vertical = 3.dp),
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Text(
                                    text = "#",
                                    fontFamily = RxMonoFont,
                                    fontSize = 9.sp,
                                    fontWeight = FontWeight.Bold,
                                    color = RxTextMuted,
                                    modifier = Modifier.width(24.dp)
                                )
                                Text(
                                    text = "SONG / ARTIST",
                                    fontFamily = RxMonoFont,
                                    fontSize = 9.sp,
                                    fontWeight = FontWeight.Bold,
                                    letterSpacing = 0.8.sp,
                                    color = RxTextMuted,
                                    modifier = Modifier.weight(1f)
                                )
                                Text(
                                    text = "WT",
                                    fontFamily = RxMonoFont,
                                    fontSize = 9.sp,
                                    fontWeight = FontWeight.Bold,
                                    letterSpacing = 0.8.sp,
                                    color = RxTextMuted
                                )
                            }
                            Box(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .height(1.dp)
                                    .background(RxBorder.copy(alpha = 0.55f))
                            )
                        }
                    }

                    // Included songs sit DIRECTLY on the ruled paper
                    if (showIncludedSection) {
                        if (filteredIncluded.isEmpty() && (!showRejectedSection || filteredRejected.isEmpty())) {
                            item {
                                Spacer(Modifier.height(6.dp))
                                PaperFormBox {
                                    Text(
                                        text = if (tracks.isEmpty()) "No songs synced yet" else "No matches for \"$searchQuery\"",
                                        style = MaterialTheme.typography.titleMedium
                                    )
                                    Spacer(Modifier.height(4.dp))
                                    Text(
                                        text = if (tracks.isEmpty()) {
                                            "Tap Run Now from Home to build this playlist and calculate every song's weight."
                                        } else {
                                            "Try a different song title, artist, or rejection reason."
                                        },
                                        style = MaterialTheme.typography.bodySmall
                                    )
                                    if (tracks.isEmpty()) {
                                        Spacer(Modifier.height(12.dp))
                                        RxSecondaryButton(text = "Run Now", onClick = onRunNow)
                                    }
                                }
                            }
                        } else if (filteredIncluded.isNotEmpty()) {
                            items(
                                filteredIncluded.size,
                                key = { idx -> "inc_${idx}_${filteredIncluded[idx].track.id}" }
                            ) { idx ->
                                val entry = filteredIncluded[idx]
                                TrackRuledRow(
                                    lineNumber = (idx + 1).toString().padStart(2, '0'),
                                    entry = entry,
                                    showOccurrences = selectedRole == ManagedPlaylistRole.TOO_MUCH || entry.occurrences > 1,
                                    showDivider = idx < filteredIncluded.lastIndex,
                                    onClick = {
                                        sheetItem = SheetSelection(
                                            track = entry.track,
                                            evaluation = entry.evaluation
                                        )
                                    }
                                )
                            }
                        }
                    }

                    // Rejected songs section sits DIRECTLY on the ruled paper with red X and tilted stamp
                    if (showRejectedSection && selectedRole != ManagedPlaylistRole.TOO_MUCH) {
                        item {
                            Spacer(Modifier.height(10.dp))
                            PaperSectionRule(
                                title = "Rejected on Last Run (${filteredRejected.size})",
                                subtitle = if (rejected.isEmpty()) {
                                    "Run PlaylistRX once to record rejected songs and reasons"
                                } else {
                                    "Tap any song to inspect its exact rejection reason and weight"
                                }
                            )
                        }
                        if (filteredRejected.isEmpty()) {
                            item {
                                Text(
                                    text = if (rejected.isEmpty()) "No rejected songs recorded yet" else "No rejected matches for \"$searchQuery\"",
                                    style = MaterialTheme.typography.bodySmall,
                                    modifier = Modifier.padding(vertical = 8.dp)
                                )
                            }
                        } else {
                            items(
                                filteredRejected.size,
                                key = { idx -> "rej_${idx}_${filteredRejected[idx].track.id}_${filteredRejected[idx].category.name}" }
                            ) { idx ->
                                val entry = filteredRejected[idx]
                                RejectedRuledRow(
                                    entry = entry,
                                    showDivider = idx < filteredRejected.lastIndex,
                                    onClick = {
                                        sheetItem = SheetSelection(
                                            track = entry.track,
                                            evaluation = entry.evaluation,
                                            rejectionReason = entry.reason,
                                            rejectionCategoryLabel = entry.category.label
                                        )
                                    }
                                )
                            }
                        }
                    }

                    item {
                        PaperSignatureFooter(
                            label = "END OF LIST",
                            formCode = "FORM PRX-02"
                        )
                    }
                }
            } else {
                // Playlist-specific settings + ALL global setting overrides
                LazyColumn(
                    state = settingsListState,
                    modifier = Modifier.fillMaxSize(),
                    contentPadding = PaddingValues(
                        start = PaperContentStartPadding,
                        end = PaperContentEndPadding,
                        top = 8.dp,
                        bottom = 18.dp
                    ),
                    verticalArrangement = Arrangement.spacedBy(12.dp)
                ) {
                    when (selectedRole) {
                        ManagedPlaylistRole.MASTER -> {
                            item {
                                RxCard(accentBorder = true) {
                                    RxSectionHeader("Master Settings", "How your main shuffled playlist is built")
                                    Spacer(Modifier.height(10.dp))
                                    RxSliderRow(
                                        title = "Master Songs Cap (before Radio)",
                                        valueText = "${settings.master.masterSongsLimit}",
                                        value = settings.master.masterSongsLimit.toFloat(),
                                        valueRange = 50f..2000f,
                                        onValueChange = { v ->
                                            val snapped = (v / 25f).roundToInt() * 25
                                            onUpdateSettings { it.copy(master = it.master.copy(masterSongsLimit = snapped)) }
                                        },
                                        subtitle = "Max songs kept from your own playlists before Radio discoveries are mixed in."
                                    )
                                    RxDivider()
                                    RxToggleRow(
                                        title = "Mix Radio Into Master",
                                        subtitle = "Blends songs from [RX] Radio into [RX] Master.",
                                        checked = settings.master.includeRadioInMaster,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(master = it.master.copy(includeRadioInMaster = c)) }
                                        }
                                    )
                                    AnimatedVisibility(visible = settings.master.includeRadioInMaster) {
                                        val estRadioSongs = (settings.radio.numberOfRadioArtists * settings.radio.radioArtistSongs).coerceAtLeast(1)
                                        val mixCount = (settings.master.radioSongsToMixIntoMaster ?: estRadioSongs).coerceIn(0, estRadioSongs)
                                        RxSliderRow(
                                            title = "Radio songs to shuffle into Master",
                                            valueText = if (mixCount >= estRadioSongs) "All ($estRadioSongs)" else "$mixCount",
                                            value = mixCount.toFloat(),
                                            valueRange = 0f..estRadioSongs.toFloat(),
                                            subtitle = "Randomly picks up to $mixCount of the ~$estRadioSongs estimated Radio songs to shuffle into Master.",
                                            onValueChange = { v ->
                                                val picked = v.roundToInt().coerceIn(0, estRadioSongs)
                                                onUpdateSettings {
                                                    it.copy(
                                                        master = it.master.copy(
                                                            radioSongsToMixIntoMaster = if (picked >= estRadioSongs) null else picked
                                                        )
                                                    )
                                                }
                                            }
                                        )
                                    }
                                    RxToggleRow(
                                        title = "Shuffle Final Order",
                                        subtitle = "Randomizes the playlist order before saving to Spotify.",
                                        checked = settings.master.shuffleMaster,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(master = it.master.copy(shuffleMaster = c)) }
                                        }
                                    )
                                    RxToggleRow(
                                        title = "Skip Excluded Title Words",
                                        subtitle = "Drops songs containing excluded words from Master too.",
                                        checked = settings.master.applyExcludedWords,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(master = it.master.copy(applyExcludedWords = c)) }
                                        }
                                    )
                                    RxDivider()
                                    val hasSrcOverride = settings.master.playlistsToIncludeOverride != null
                                    OverrideToggleHeader(
                                        label = "Source Playlists",
                                        inheritedSummary = "${settings.global.playlistsToInclude.size} global playlists",
                                        isOverridden = hasSrcOverride,
                                        onToggleOverride = { overrideOn ->
                                            onUpdateSettings {
                                                it.copy(
                                                    master = it.master.copy(
                                                        playlistsToIncludeOverride = if (overrideOn) it.global.playlistsToInclude else null
                                                    )
                                                )
                                            }
                                        }
                                    )
                                    if (hasSrcOverride) {
                                        Spacer(Modifier.height(6.dp))
                                        Text(
                                            text = settings.master.playlistsToIncludeOverride.orEmpty().joinToString(", ")
                                                .ifBlank { "None selected" },
                                            style = MaterialTheme.typography.bodySmall
                                        )
                                        Spacer(Modifier.height(8.dp))
                                        RxSecondaryButton(
                                            text = "Pick Master Sources",
                                            onClick = {
                                                onLoadPlaylists()
                                                showSourcePicker = true
                                            }
                                        )
                                    }
                                }
                            }
                        }
                        ManagedPlaylistRole.RADIO -> {
                            item {
                                val estSongs = settings.radio.numberOfRadioArtists * settings.radio.radioArtistSongs
                                RxCard(accentBorder = true) {
                                    RxSectionHeader(
                                        "Radio Settings",
                                        "Estimated pool: ~$estSongs songs before weight filtering"
                                    )
                                    Spacer(Modifier.height(10.dp))
                                    RxSliderRow(
                                        title = "Seed Artists from Master",
                                        valueText = "${settings.radio.numberOfRadioArtists}",
                                        value = settings.radio.numberOfRadioArtists.toFloat(),
                                        valueRange = 5f..200f,
                                        onValueChange = { v ->
                                            onUpdateSettings { it.copy(radio = it.radio.copy(numberOfRadioArtists = v.roundToInt())) }
                                        }
                                    )
                                    RxSliderRow(
                                        title = "Songs per Artist",
                                        valueText = "${settings.radio.radioArtistSongs}",
                                        value = settings.radio.radioArtistSongs.toFloat(),
                                        valueRange = 1f..10f,
                                        steps = 8,
                                        onValueChange = { v ->
                                            onUpdateSettings { it.copy(radio = it.radio.copy(radioArtistSongs = v.roundToInt())) }
                                        }
                                    )
                                    RxDivider()
                                    RxToggleRow(
                                        title = "Filter Radio Songs by Weight",
                                        subtitle = "Applies your weight penalties so overplayed songs show up less often.",
                                        checked = settings.radio.removeRadioSongsByWeight,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(radio = it.radio.copy(removeRadioSongsByWeight = c)) }
                                        }
                                    )
                                    RxToggleRow(
                                        title = "Lower Weight for Overplayed Artists",
                                        subtitle = "Off by default to match original PlaylistRX.py Radio behavior.",
                                        checked = settings.radio.applyArtistTooMuchPenalty,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(radio = it.radio.copy(applyArtistTooMuchPenalty = c)) }
                                        }
                                    )
                                    RxToggleRow(
                                        title = "Skip Excluded Title Words",
                                        subtitle = "Filters out Live, Commentary, Documentary, etc.",
                                        checked = settings.radio.applyExcludedWords,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(radio = it.radio.copy(applyExcludedWords = c)) }
                                        }
                                    )
                                    RxDivider()
                                    RxToggleRow(
                                        title = "Similar Artist Hops",
                                        subtitle = "Swap a % of seed artists for similar artists (uses Spotify or Deezer, e.g. Black Sabbath → Metallica).",
                                        checked = settings.radio.similarArtistHopsEnabled,
                                        onCheckedChange = { c ->
                                            onUpdateSettings { it.copy(radio = it.radio.copy(similarArtistHopsEnabled = c)) }
                                        }
                                    )
                                    AnimatedVisibility(visible = settings.radio.similarArtistHopsEnabled) {
                                        RxSliderRow(
                                            title = "Similar Artist Hop %",
                                            valueText = "${settings.radio.similarArtistHopsPercent}%",
                                            value = settings.radio.similarArtistHopsPercent.toFloat(),
                                            valueRange = 0f..100f,
                                            subtitle = "${settings.radio.similarArtistHopsPercent}% hopped to similar artists · ${100 - settings.radio.similarArtistHopsPercent}% directly from your sources.",
                                            onValueChange = { v ->
                                                onUpdateSettings { it.copy(radio = it.radio.copy(similarArtistHopsPercent = v.roundToInt())) }
                                            }
                                        )
                                    }
                                    Spacer(Modifier.height(6.dp))
                                    OutlinedTextField(
                                        value = settings.radio.artistTopTracksMarket,
                                        onValueChange = { m ->
                                            onUpdateSettings {
                                                it.copy(radio = it.radio.copy(artistTopTracksMarket = m.uppercase().take(2)))
                                            }
                                        },
                                        label = { Text("Top Tracks Market (2-letter ISO code)", fontSize = 12.sp) },
                                        singleLine = true,
                                        modifier = Modifier.fillMaxWidth(),
                                        shape = RoundedCornerShape(6.dp),
                                        colors = OutlinedTextFieldDefaults.colors(
                                            focusedBorderColor = RxBorderStrong,
                                            unfocusedBorderColor = RxBorder,
                                            focusedTextColor = RxInk,
                                            unfocusedTextColor = RxInk,
                                            focusedContainerColor = RxCanvas,
                                            unfocusedContainerColor = RxCanvas
                                        )
                                    )
                                }
                            }
                        }
                        ManagedPlaylistRole.TOO_MUCH -> {
                            item {
                                val gw = settings.global.weighting
                                val gMod = settings.global.weightModifier
                                fun shuffleInPct(basePenalty: Float): Int {
                                    val effBase = gw.baseWeight.coerceIn(0f, WeightCalculator.MAX_WEIGHT)
                                    val after = (effBase - basePenalty * gMod).coerceIn(gw.minWeight, WeightCalculator.MAX_WEIGHT)
                                    return if (effBase > 0f) ((after / effBase) * 100f).roundToInt().coerceIn(0, 100) else 0
                                }
                                fun filteredOutPct(basePenalty: Float): Int = (100 - shuffleInPct(basePenalty)).coerceIn(0, 100)
                                RxCard(accentBorder = true) {
                                    RxSectionHeader("How Songs I Hear Too Much Works")
                                    Spacer(Modifier.height(6.dp))
                                    Text(
                                        text = "PlaylistRX NEVER adds or removes songs from $playlistName. " +
                                            "Add songs to it inside Spotify (add the same song 2× or 3× for a stronger penalty). " +
                                            "Adjust the global weight impact for this playlist below.",
                                        style = MaterialTheme.typography.bodyMedium
                                    )
                                }
                                Spacer(Modifier.height(12.dp))
                                RxCard {
                                    RxSectionHeader(
                                        "Songs I Hear Too Much Weight Impact",
                                        "Global penalties applied to all [RX] playlists (${WeightCalculator.trimNum(gMod)}× multiplier)"
                                    )
                                    Spacer(Modifier.height(8.dp))
                                    RxSliderRow(
                                        title = "In \"Songs I Hear Too Much\" Once (1×)",
                                        valueText = "-${WeightCalculator.trimNum(gw.tooMuchOncePenalty)}",
                                        value = gw.tooMuchOncePenalty,
                                        valueRange = 0f..10f,
                                        subtitle = "A song added to \"Songs I Hear Too Much\" once has a ${filteredOutPct(gw.tooMuchOncePenalty)}% chance to be filtered out each run",
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(global = it.global.copy(weighting = it.global.weighting.copy(tooMuchOncePenalty = WeightCalculator.roundTenth(v))))
                                            }
                                        }
                                    )
                                    RxSliderRow(
                                        title = "In \"Songs I Hear Too Much\" Twice (2×)",
                                        valueText = "-${WeightCalculator.trimNum(gw.tooMuchTwicePenalty)}",
                                        value = gw.tooMuchTwicePenalty,
                                        valueRange = 0f..10f,
                                        subtitle = "A song added to \"Songs I Hear Too Much\" twice has a ${filteredOutPct(gw.tooMuchTwicePenalty)}% chance to be filtered out each run",
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(global = it.global.copy(weighting = it.global.weighting.copy(tooMuchTwicePenalty = WeightCalculator.roundTenth(v))))
                                            }
                                        }
                                    )
                                    RxSliderRow(
                                        title = "In \"Songs I Hear Too Much\" 3+ Times",
                                        valueText = "-${WeightCalculator.trimNum(gw.tooMuchThreePlusPenalty)}",
                                        value = gw.tooMuchThreePlusPenalty,
                                        valueRange = 0f..10f,
                                        subtitle = "A song added to \"Songs I Hear Too Much\" 3 or more times has a ${filteredOutPct(gw.tooMuchThreePlusPenalty)}% chance to be filtered out each run",
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(global = it.global.copy(weighting = it.global.weighting.copy(tooMuchThreePlusPenalty = WeightCalculator.roundTenth(v))))
                                            }
                                        }
                                    )
                                    RxDivider()
                                    RxSliderRow(
                                        title = "Artist I Hear Too Much 3x",
                                        valueText = "-${WeightCalculator.trimNum(gw.artistTooMuchTier1Penalty)}",
                                        value = gw.artistTooMuchTier1Penalty,
                                        valueRange = 0f..10f,
                                        subtitle = "All songs by an artist with 3 or more songs in \"Songs I Hear Too Much\" have a ${filteredOutPct(gw.artistTooMuchTier1Penalty)}% chance to be filtered out",
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(global = it.global.copy(weighting = it.global.weighting.copy(artistTooMuchTier1Penalty = WeightCalculator.roundTenth(v))))
                                            }
                                        }
                                    )
                                    RxSliderRow(
                                        title = "Artist I Hear Too Much 6x",
                                        valueText = "-${WeightCalculator.trimNum(gw.artistTooMuchTier2Penalty)}",
                                        value = gw.artistTooMuchTier2Penalty,
                                        valueRange = 0f..10f,
                                        subtitle = "All songs by an artist with 6 or more songs in \"Songs I Hear Too Much\" have a ${filteredOutPct(gw.artistTooMuchTier2Penalty)}% chance to be filtered out",
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(global = it.global.copy(weighting = it.global.weighting.copy(artistTooMuchTier2Penalty = WeightCalculator.roundTenth(v))))
                                            }
                                        }
                                    )
                                    RxDivider()
                                    RxSliderRow(
                                        title = "Auto-Blacklist Artist After",
                                        valueText = "${gw.artistBlacklistMinSongs}+ songs",
                                        value = gw.artistBlacklistMinSongs.toFloat(),
                                        valueRange = 3f..30f,
                                        subtitle = "When an artist reaches this many songs in Songs I Hear Too Much, every song by them is hidden completely.",
                                        onValueChange = { v ->
                                            onUpdateSettings {
                                                it.copy(global = it.global.copy(weighting = it.global.weighting.copy(artistBlacklistMinSongs = v.roundToInt())))
                                            }
                                        }
                                    )
                                }
                            }
                        }
                    }

                    // ALL Global Setting Overrides
                    item {
                        fun saveOverrides(newOvr: PlaylistOverrideConfig) {
                            onUpdateSettings {
                                when (selectedRole) {
                                    ManagedPlaylistRole.MASTER -> it.copy(master = it.master.copy(overrides = newOvr))
                                    ManagedPlaylistRole.RADIO -> it.copy(radio = it.radio.copy(overrides = newOvr))
                                    ManagedPlaylistRole.TOO_MUCH -> it.copy(tooMuch = it.tooMuch.copy(overrides = newOvr))
                                }
                            }
                        }

                        RxCard {
                            RxSectionHeader(
                                title = "Global Setting Overrides",
                                subtitle = "All global settings apply by default — toggle any rule to customize ${selectedRole.shortTitle}"
                            )
                            Spacer(Modifier.height(8.dp))

                            // 1. Weight Penalty Multiplier
                            OverrideToggleHeader(
                                label = "Weight Penalty Multiplier",
                                inheritedSummary = "${WeightCalculator.trimNum(settings.global.weightModifier)}×",
                                isOverridden = overrides.weightModifierOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(overrides.copy(weightModifierOverride = if (on) settings.global.weightModifier else null))
                                }
                            )
                            overrides.weightModifierOverride?.let { modOvr ->
                                RxSliderRow(
                                    title = "Custom Weight Penalty Multiplier",
                                    valueText = "${WeightCalculator.trimNum(modOvr)}×",
                                    value = modOvr,
                                    valueRange = 0f..3f,
                                    subtitle = "How aggressively songs are filtered out for this playlist. Setting to 2x makes songs twice as likely to be filtered out",
                                    onValueChange = { v ->
                                        saveOverrides(overrides.copy(weightModifierOverride = WeightCalculator.roundTenth(v)))
                                    }
                                )
                            }

                            RxDivider()

                            // 2. Remove Duplicate Songs
                            OverrideToggleHeader(
                                label = "Remove Duplicate Songs",
                                inheritedSummary = if (settings.global.deduplicateByTitleAndArtist) "On" else "Off",
                                isOverridden = overrides.deduplicateByTitleAndArtistOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(
                                        overrides.copy(
                                            deduplicateByTitleAndArtistOverride = if (on) settings.global.deduplicateByTitleAndArtist else null
                                        )
                                    )
                                }
                            )
                            overrides.deduplicateByTitleAndArtistOverride?.let { dedup ->
                                RxToggleRow(
                                    title = "Deduplicate for ${selectedRole.shortTitle}",
                                    checked = dedup,
                                    onCheckedChange = { c ->
                                        saveOverrides(overrides.copy(deduplicateByTitleAndArtistOverride = c))
                                    }
                                )
                            }

                            RxDivider()

                            // 3. Listening History Window
                            OverrideToggleHeader(
                                label = "Listening History Window",
                                inheritedSummary = settings.global.topTracksTimeRange.label,
                                isOverridden = overrides.topTracksTimeRangeOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(
                                        overrides.copy(
                                            topTracksTimeRangeOverride = if (on) settings.global.topTracksTimeRange else null
                                        )
                                    )
                                }
                            )
                            overrides.topTracksTimeRangeOverride?.let { activeRange ->
                                FlowRow(
                                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                                    verticalArrangement = Arrangement.spacedBy(6.dp),
                                    modifier = Modifier.padding(top = 6.dp)
                                ) {
                                    TopTracksTimeRange.entries.forEach { range ->
                                        val active = activeRange == range
                                        Box(
                                            modifier = Modifier
                                                .clip(RoundedCornerShape(5.dp))
                                                .background(if (active) RxRedWash else RxCanvas)
                                                .border(1.dp, if (active) RxRed else RxBorder, RoundedCornerShape(5.dp))
                                                .clickable { saveOverrides(overrides.copy(topTracksTimeRangeOverride = range)) }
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
                            }

                            RxDivider()

                            // 5. Overplayed Artist Penalty
                            OverrideToggleHeader(
                                label = "Overplayed Artist Penalty",
                                inheritedSummary = if (settings.global.artistIHearTooMuchEnabled) "On" else "Off",
                                isOverridden = overrides.artistIHearTooMuchOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(overrides.copy(artistIHearTooMuchOverride = if (on) settings.global.artistIHearTooMuchEnabled else null))
                                }
                            )
                            overrides.artistIHearTooMuchOverride?.let { en ->
                                RxToggleRow(
                                    title = "Enable for ${selectedRole.shortTitle}",
                                    checked = en,
                                    onCheckedChange = { c -> saveOverrides(overrides.copy(artistIHearTooMuchOverride = c)) }
                                )
                            }

                            RxDivider()

                            // 6. Artist Blacklist
                            OverrideToggleHeader(
                                label = "Artist Blacklist",
                                inheritedSummary = if (settings.global.artistBlacklistEnabled) "On" else "Off",
                                isOverridden = overrides.artistBlacklistOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(overrides.copy(artistBlacklistOverride = if (on) settings.global.artistBlacklistEnabled else null))
                                }
                            )
                            overrides.artistBlacklistOverride?.let { en ->
                                RxToggleRow(
                                    title = "Blacklist enabled for ${selectedRole.shortTitle}",
                                    checked = en,
                                    onCheckedChange = { c -> saveOverrides(overrides.copy(artistBlacklistOverride = c)) }
                                )
                            }

                            RxDivider()

                            // 7. Manual Artist Blacklist
                            OverrideToggleHeader(
                                label = "Manual Artist Blacklist",
                                inheritedSummary = "${settings.global.manualArtistBlacklist.size} artists",
                                isOverridden = overrides.manualArtistBlacklistOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(
                                        overrides.copy(
                                            manualArtistBlacklistOverride = if (on) settings.global.manualArtistBlacklist else null
                                        )
                                    )
                                }
                            )
                            overrides.manualArtistBlacklistOverride?.let { list ->
                                RxEditableChipList(
                                    title = "Custom Blacklisted Artists",
                                    items = list,
                                    placeholder = "Artist name…",
                                    onAdd = { a -> saveOverrides(overrides.copy(manualArtistBlacklistOverride = (list + a).distinct())) },
                                    onRemove = { a -> saveOverrides(overrides.copy(manualArtistBlacklistOverride = list - a)) }
                                )
                            }

                            RxDivider()

                            // 8. Excluded Title Words
                            OverrideToggleHeader(
                                label = "Excluded Title Words",
                                inheritedSummary = "${settings.global.excludedWords.size} words",
                                isOverridden = overrides.excludedWordsOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(overrides.copy(excludedWordsOverride = if (on) settings.global.excludedWords else null))
                                }
                            )
                            overrides.excludedWordsOverride?.let { words ->
                                RxEditableChipList(
                                    title = "Custom Excluded Words",
                                    items = words,
                                    placeholder = "Word (e.g. Live)…",
                                    onAdd = { w -> saveOverrides(overrides.copy(excludedWordsOverride = (words + w).distinct())) },
                                    onRemove = { w -> saveOverrides(overrides.copy(excludedWordsOverride = words - w)) }
                                )
                            }

                            RxDivider()

                            // 9. Starting Weight for Songs Not in Your Playlists
                            OverrideToggleHeader(
                                label = "Starting Weight for Songs Not in Your Playlists",
                                inheritedSummary = WeightCalculator.trimNum(settings.global.weighting.notInUserPlaylistsBaseWeight),
                                isOverridden = overrides.notInUserPlaylistsBaseWeightOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(
                                        overrides.copy(
                                            notInUserPlaylistsBaseWeightOverride = if (on) settings.global.weighting.notInUserPlaylistsBaseWeight else null
                                        )
                                    )
                                }
                            )
                            overrides.notInUserPlaylistsBaseWeightOverride?.let { notInVal ->
                                val clampedNotIn = notInVal.coerceIn(0f, WeightCalculator.MAX_WEIGHT)
                                RxSliderRow(
                                    title = "Custom Starting Weight (Not in Playlists)",
                                    valueText = WeightCalculator.trimNum(clampedNotIn),
                                    value = clampedNotIn,
                                    valueRange = 0f..10f,
                                    subtitle = "Applies to songs not saved in any of your personal Spotify playlists (excludes Spotify auto-playlists).",
                                    onValueChange = { v ->
                                        saveOverrides(
                                            overrides.copy(
                                                notInUserPlaylistsBaseWeightOverride = WeightCalculator.roundTenth(v)
                                            )
                                        )
                                    }
                                )
                            }

                            RxDivider()

                            // 10. Full Custom Weighting Rules
                            OverrideToggleHeader(
                                label = "Custom Weighting Rules",
                                inheritedSummary = "Global formula",
                                isOverridden = overrides.weightingOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(overrides.copy(weightingOverride = if (on) settings.global.weighting else null))
                                }
                            )
                            overrides.weightingOverride?.let { w ->
                                val effMod = overrides.weightModifierOverride ?: settings.global.weightModifier
                                fun shuffleInPct(basePenalty: Float): Int {
                                    val effBase = w.baseWeight.coerceIn(0f, WeightCalculator.MAX_WEIGHT)
                                    val after = (effBase - basePenalty * effMod).coerceIn(w.minWeight, WeightCalculator.MAX_WEIGHT)
                                    return if (effBase > 0f) ((after / effBase) * 100f).roundToInt().coerceIn(0, 100) else 0
                                }
                                fun filteredOutPct(basePenalty: Float): Int = (100 - shuffleInPct(basePenalty)).coerceIn(0, 100)
                                RxSliderRow(
                                    title = "Starting Weight for Songs in Your Playlists",
                                    valueText = WeightCalculator.trimNum(w.baseWeight.coerceIn(1f, 10f)),
                                    value = w.baseWeight.coerceIn(1f, 10f),
                                    valueRange = 1f..10f,
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(baseWeight = WeightCalculator.roundTenth(v), maxWeight = WeightCalculator.MAX_WEIGHT))) }
                                )
                                RxSliderRow(
                                    title = "Starting Weight for Songs Not in Your Playlists",
                                    valueText = WeightCalculator.trimNum(w.notInUserPlaylistsBaseWeight.coerceIn(0f, 10f)),
                                    value = w.notInUserPlaylistsBaseWeight.coerceIn(0f, 10f),
                                    valueRange = 0f..10f,
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(notInUserPlaylistsBaseWeight = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "In \"Songs I Hear Too Much\" Once (1×)",
                                    valueText = "-${WeightCalculator.trimNum(w.tooMuchOncePenalty)}",
                                    value = w.tooMuchOncePenalty,
                                    valueRange = 0f..10f,
                                    subtitle = "A song added to \"Songs I Hear Too Much\" once has a ${filteredOutPct(w.tooMuchOncePenalty)}% chance to be filtered out each run",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(tooMuchOncePenalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "In \"Songs I Hear Too Much\" Twice (2×)",
                                    valueText = "-${WeightCalculator.trimNum(w.tooMuchTwicePenalty)}",
                                    value = w.tooMuchTwicePenalty,
                                    valueRange = 0f..10f,
                                    subtitle = "A song added to \"Songs I Hear Too Much\" twice has a ${filteredOutPct(w.tooMuchTwicePenalty)}% chance to be filtered out each run",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(tooMuchTwicePenalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "In \"Songs I Hear Too Much\" 3+ Times",
                                    valueText = "-${WeightCalculator.trimNum(w.tooMuchThreePlusPenalty)}",
                                    value = w.tooMuchThreePlusPenalty,
                                    valueRange = 0f..10f,
                                    subtitle = "A song added to \"Songs I Hear Too Much\" 3 or more times has a ${filteredOutPct(w.tooMuchThreePlusPenalty)}% chance to be filtered out each run",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(tooMuchThreePlusPenalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "Artist I Hear Too Much 3x",
                                    valueText = "-${WeightCalculator.trimNum(w.artistTooMuchTier1Penalty)}",
                                    value = w.artistTooMuchTier1Penalty,
                                    valueRange = 0f..10f,
                                    subtitle = "All songs by an artist with 3 or more songs in \"Songs I Hear Too Much\" have a ${filteredOutPct(w.artistTooMuchTier1Penalty)}% chance to be filtered out",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(artistTooMuchTier1Penalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "Artist I Hear Too Much 6x",
                                    valueText = "-${WeightCalculator.trimNum(w.artistTooMuchTier2Penalty)}",
                                    value = w.artistTooMuchTier2Penalty,
                                    valueRange = 0f..10f,
                                    subtitle = "All songs by an artist with 6 or more songs in \"Songs I Hear Too Much\" have a ${filteredOutPct(w.artistTooMuchTier2Penalty)}% chance to be filtered out",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(artistTooMuchTier2Penalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "Auto-Blacklist Artist After",
                                    valueText = "${w.artistBlacklistMinSongs}+ songs",
                                    value = w.artistBlacklistMinSongs.toFloat(),
                                    valueRange = 3f..30f,
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(artistBlacklistMinSongs = v.roundToInt()))) }
                                )
                                RxSliderRow(
                                    title = "Top 50 songs penalty",
                                    valueText = "-${WeightCalculator.trimNum(w.topTier1Penalty)}",
                                    value = w.topTier1Penalty,
                                    valueRange = 0f..10f,
                                    subtitle = "Your top 50 most listened to songs have a ${filteredOutPct(w.topTier1Penalty)}% chance to be filtered out each run",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(topTier1Penalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "Top 100 songs penalty",
                                    valueText = "-${WeightCalculator.trimNum(w.topTier2Penalty)}",
                                    value = w.topTier2Penalty,
                                    valueRange = 0f..10f,
                                    subtitle = "Your top 100 most listened to songs have a ${filteredOutPct(w.topTier2Penalty)}% chance to be filtered out each run",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(topTier2Penalty = WeightCalculator.roundTenth(v)))) }
                                )
                                RxSliderRow(
                                    title = "Top 200 songs penalty",
                                    valueText = "-${WeightCalculator.trimNum(w.topTier3Penalty)}",
                                    value = w.topTier3Penalty,
                                    valueRange = 0f..10f,
                                    subtitle = "Your top 200 most listened to songs have a ${filteredOutPct(w.topTier3Penalty)}% chance to be filtered out each run",
                                    onValueChange = { v -> saveOverrides(overrides.copy(weightingOverride = w.copy(topTier3Penalty = WeightCalculator.roundTenth(v)))) }
                                )
                            }

                            // 11. Content Filters Override (Genre, Release Year, Intensity / BPM)
                            RxDivider()
                            OverrideToggleHeader(
                                label = "Content Filters (Genre, Year, Intensity)",
                                inheritedSummary = if (settings.global.filters.hasAnyActiveFilter) "Global active" else "Off",
                                isOverridden = overrides.filtersOverride != null,
                                onToggleOverride = { on ->
                                    saveOverrides(overrides.copy(filtersOverride = if (on) settings.global.filters else null))
                                }
                            )
                            overrides.filtersOverride?.let { f ->
                                Spacer(Modifier.height(6.dp))
                                val effMod = overrides.weightModifierOverride ?: settings.global.weightModifier
                                val effW = overrides.weightingOverride ?: settings.global.weighting
                                TrackFiltersEditor(
                                    filters = f,
                                    weightModifier = effMod,
                                    baseWeight = effW.baseWeight,
                                    minWeight = effW.minWeight,
                                    onChange = { next -> saveOverrides(overrides.copy(filtersOverride = next)) }
                                )
                            }

                            if (overrideCount > 0) {
                                RxDivider()
                                RxSecondaryButton(
                                    text = "Reset All Overrides to Global",
                                    onClick = {
                                        saveOverrides(PlaylistOverrideConfig())
                                        if (selectedRole == ManagedPlaylistRole.MASTER) {
                                            onUpdateSettings { it.copy(master = it.master.copy(playlistsToIncludeOverride = null)) }
                                        }
                                    },
                                    modifier = Modifier.fillMaxWidth()
                                )
                            }
                        }
                        PaperSignatureFooter(
                            label = "PLAYLIST OVERRIDES",
                            formCode = "FORM PRX-02B"
                        )
                    }
                }
            }
        }
    }

    sheetItem?.let { item ->
        ModalBottomSheet(
            onDismissRequest = { sheetItem = null },
            containerColor = RxSurface,
            contentColor = RxInk
        ) {
            WeightBreakdownSheet(item, activeFilters = settings.resolveFor(selectedRole).filters)
        }
    }

    if (showSourcePicker) {
        SourcePlaylistPickerDialog(
            available = availablePlaylists,
            selected = settings.master.playlistsToIncludeOverride ?: settings.global.playlistsToInclude,
            loading = loadingPlaylists,
            onDismiss = { showSourcePicker = false },
            onSave = { picked ->
                onUpdateSettings { it.copy(master = it.master.copy(playlistsToIncludeOverride = picked)) }
                showSourcePicker = false
            }
        )
    }
}

@Composable
private fun TrackRuledRow(
    lineNumber: String,
    entry: PlaylistTrackEntry,
    showOccurrences: Boolean,
    showDivider: Boolean,
    onClick: () -> Unit
) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clickable { onClick() }
    ) {
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(vertical = 8.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Text(
                text = lineNumber,
                fontFamily = RxMonoFont,
                fontSize = 10.sp,
                color = RxTextMuted.copy(alpha = 0.72f),
                modifier = Modifier.width(24.dp)
            )
            Box(
                modifier = Modifier
                    .padding(end = 2.dp, bottom = 2.dp)
                    .drawBehind {
                        drawRect(
                            color = RxPaperShadow.copy(alpha = 0.75f),
                            topLeft = Offset(1.5.dp.toPx(), 1.5.dp.toPx()),
                            size = Size(size.width, size.height)
                        )
                    }
            ) {
                Box(
                    modifier = Modifier
                        .size(40.dp)
                        .clip(RoundedCornerShape(3.dp))
                        .background(RxSurfaceElevated)
                        .border(1.dp, RxBorder, RoundedCornerShape(3.dp)),
                    contentAlignment = Alignment.Center
                ) {
                    if (!entry.track.albumArtUrl.isNullOrBlank()) {
                        AsyncImage(
                            model = entry.track.albumArtUrl,
                            contentDescription = null,
                            contentScale = ContentScale.Crop,
                            modifier = Modifier.fillMaxSize()
                        )
                    } else {
                        RxIcons.MusicNote(color = RxTextMuted, size = 18.dp)
                    }
                }
            }
            Spacer(Modifier.width(10.dp))
            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = entry.track.name,
                    style = MaterialTheme.typography.titleSmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
                Spacer(Modifier.height(1.dp))
                Text(
                    text = entry.track.artistName,
                    style = MaterialTheme.typography.bodySmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
            }
            if (showOccurrences && entry.occurrences > 1) {
                RxBadgeTag(
                    text = "${entry.occurrences}×",
                    fg = WeightModerate,
                    bg = WeightModerateWash,
                    modifier = Modifier.padding(end = 6.dp)
                )
            }
            WeightBadge(entry.evaluation)
        }
        if (showDivider) {
            PaperTearDivider(compact = true)
        }
    }
}

@Composable
private fun RejectedRuledRow(
    entry: RejectedTrackEntry,
    showDivider: Boolean,
    onClick: () -> Unit
) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clickable { onClick() }
    ) {
        Column(
            modifier = Modifier
                .fillMaxWidth()
                .background(WeightZeroWash.copy(alpha = 0.24f))
                .padding(vertical = 8.dp, horizontal = 2.dp)
        ) {
            Row(verticalAlignment = Alignment.CenterVertically) {
                Text(
                    text = "×",
                    fontFamily = RxMonoFont,
                    fontSize = 15.sp,
                    fontWeight = FontWeight.ExtraBold,
                    color = RxRedBright,
                    modifier = Modifier.width(22.dp)
                )
                Box(
                    modifier = Modifier
                        .size(38.dp)
                        .clip(RoundedCornerShape(3.dp))
                        .background(RxSurface)
                        .border(1.dp, RxRed.copy(alpha = 0.65f), RoundedCornerShape(3.dp)),
                    contentAlignment = Alignment.Center
                ) {
                    if (!entry.track.albumArtUrl.isNullOrBlank()) {
                        AsyncImage(
                            model = entry.track.albumArtUrl,
                            contentDescription = null,
                            contentScale = ContentScale.Crop,
                            modifier = Modifier.fillMaxSize()
                        )
                    } else {
                        RxIcons.MusicNote(color = RxRedBright, size = 16.dp)
                    }
                }
                Spacer(Modifier.width(10.dp))
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = entry.track.name,
                        style = MaterialTheme.typography.titleSmall,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                    Text(
                        text = entry.track.artistName,
                        style = MaterialTheme.typography.bodySmall,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis
                    )
                }
                Spacer(Modifier.width(6.dp))
                PaperStamp(
                    text = "REJECTED",
                    color = RxRedBright,
                    bgColor = WeightZeroWash.copy(alpha = 0.78f),
                    rotationDeg = -3f
                )
            }
            Spacer(Modifier.height(4.dp))
            Text(
                text = "${entry.category.label}: ${entry.reason}",
                style = MaterialTheme.typography.bodySmall.copy(
                    color = RxInk,
                    fontWeight = FontWeight.Medium
                ),
                modifier = Modifier.padding(start = 22.dp)
            )
        }
        if (showDivider) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .height(0.8.dp)
                    .background(RxRed.copy(alpha = 0.25f))
            )
        }
    }
}

@Composable
private fun WeightBreakdownSheet(
    item: SheetSelection,
    activeFilters: TrackFilterConfig
) {
    val eval = item.evaluation
    val (fg, bg) = weightColors(eval.finalWeight, eval.isBlacklisted)
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .verticalScroll(rememberScrollState())
            .padding(horizontal = 20.dp, vertical = 10.dp)
            .padding(bottom = 28.dp)
    ) {
        Text(
            text = "℞  WEIGHT BREAKDOWN",
            fontFamily = RxMonoFont,
            fontSize = 10.sp,
            fontWeight = FontWeight.Bold,
            letterSpacing = 1.2.sp,
            color = RxRedBright
        )
        Spacer(Modifier.height(8.dp))
        Text(text = item.track.name, style = MaterialTheme.typography.titleLarge)
        Text(text = item.track.artistName, style = MaterialTheme.typography.bodyMedium)
        val extraMeta = buildList {
            item.track.releaseYear?.let { add("$it") }
            val shownIntensity = item.track.intensityScore
                ?: if (activeFilters.intensityFilterEnabled) GenreIntensityEstimator.computeGuaranteedIntensity(item.track) else null
            shownIntensity?.let { add("Intensity $it/100") }
            if (item.track.artistGenres.isNotEmpty()) add(item.track.artistGenres.take(3).joinToString(", "))
        }
        if (extraMeta.isNotEmpty()) {
            Spacer(Modifier.height(4.dp))
            Text(
                text = extraMeta.joinToString(" · "),
                fontFamily = RxMonoFont,
                fontSize = 10.sp,
                color = RxTextSecondary
            )
        }
        Spacer(Modifier.height(12.dp))

        if (!item.rejectionReason.isNullOrBlank()) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(bottom = 12.dp)
                    .clip(RoundedCornerShape(6.dp))
                    .background(WeightZeroWash)
                    .border(1.dp, RxRed, RoundedCornerShape(6.dp))
                    .padding(12.dp)
            ) {
                Column {
                    Text(
                        text = "WHY IT WAS REJECTED · ${(item.rejectionCategoryLabel ?: "FILTERED").uppercase()}",
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        fontWeight = FontWeight.Bold,
                        color = RxRedBright
                    )
                    Spacer(Modifier.height(3.dp))
                    Text(
                        text = item.rejectionReason,
                        style = MaterialTheme.typography.bodySmall.copy(color = RxInk)
                    )
                }
            }
        }

        if (activeFilters.hasAnyActiveFilter) {
            ActiveFilterValuesSection(
                track = item.track,
                filters = activeFilters,
                modifier = Modifier.padding(bottom = 12.dp)
            )
        }

        Row(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(6.dp))
                .background(bg)
                .border(1.dp, fg.copy(alpha = 0.55f), RoundedCornerShape(6.dp))
                .padding(14.dp),
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = Alignment.CenterVertically
        ) {
            Column {
                Text(
                    text = if (eval.isBlacklisted) "BLACKLISTED" else "FINAL WEIGHT",
                    fontFamily = RxMonoFont,
                    fontSize = 10.sp,
                    color = fg
                )
                Text(
                    text = if (eval.isBlacklisted) "Hidden from [RX] playlists"
                    else "${(eval.inclusionProbability * 100).roundToInt()}% chance of inclusion",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxInk)
                )
            }
            Text(
                text = if (eval.isBlacklisted) "0.0" else WeightCalculator.trimNum(eval.finalWeight),
                fontFamily = RxMonoFont,
                fontSize = 26.sp,
                fontWeight = FontWeight.Bold,
                color = fg
            )
        }

        Spacer(Modifier.height(14.dp))

        Row(
            modifier = Modifier.fillMaxWidth().padding(vertical = 4.dp),
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Text(
                text = if (eval.notInUserPlaylist) "Starting weight (not in your playlists)" else "Starting weight",
                style = MaterialTheme.typography.bodyMedium
            )
            Text(
                WeightCalculator.trimNum(eval.baseWeight),
                fontFamily = RxMonoFont,
                fontSize = 13.sp,
                color = RxInk
            )
        }
        eval.breakdown.forEach { adj ->
            RxDivider()
            Row(
                modifier = Modifier.fillMaxWidth().padding(vertical = 4.dp),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(adj.label, style = MaterialTheme.typography.titleSmall)
                    Text(adj.detail, style = MaterialTheme.typography.bodySmall)
                }
                Text(
                    text = WeightCalculator.trimNum(adj.delta),
                    fontFamily = RxMonoFont,
                    fontSize = 13.sp,
                    fontWeight = FontWeight.Bold,
                    color = WeightZero
                )
            }
        }
        if (eval.breakdown.isEmpty()) {
            Spacer(Modifier.height(6.dp))
            Text(
                text = "No penalties applied — full rotation odds.",
                style = MaterialTheme.typography.bodySmall
            )
        }
    }
}

private data class OverplayedArtistChip(
    val name: String,
    val label: String,
    val isBlacklisted: Boolean,
    val isManual: Boolean
)

@Composable
private fun OverplayedArtistsCard(
    fatigue: List<ArtistFatigueEntry>,
    manualBlacklist: List<String>,
    ignoredArtists: List<String>,
    onAddArtist: (String) -> Unit,
    onRemoveArtist: (name: String, isManual: Boolean) -> Unit
) {
    val ignoredLower = remember(ignoredArtists) {
        ignoredArtists.map { it.trim().lowercase() }.filter { it.isNotEmpty() }.toSet()
    }
    val chips = remember(fatigue, manualBlacklist, ignoredLower) {
        val list = mutableListOf<OverplayedArtistChip>()
        val seen = mutableSetOf<String>()
        fatigue
            .filter { (it.isBlacklisted || it.appliedPenalty > 0f) && it.artistName.trim().lowercase() !in ignoredLower }
            .forEach { item ->
                val key = item.artistName.trim().lowercase()
                if (seen.add(key)) {
                    val label = if (item.isBlacklisted) {
                        "${item.artistName} (${item.tooMuchSongCount}) BLK"
                    } else {
                        "${item.artistName} (${item.tooMuchSongCount}) -${WeightCalculator.trimNum(item.appliedPenalty)}"
                    }
                    list += OverplayedArtistChip(
                        name = item.artistName,
                        label = label,
                        isBlacklisted = item.isBlacklisted,
                        isManual = false
                    )
                }
            }
        manualBlacklist
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .forEach { name ->
                val key = name.lowercase()
                if (seen.add(key)) {
                    list += OverplayedArtistChip(
                        name = name,
                        label = "$name · BLK",
                        isBlacklisted = true,
                        isManual = true
                    )
                }
            }
        list
    }

    var artistDraft by remember { mutableStateOf("") }

    PaperFormBox(fillAlpha = 0.44f) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Text(
                text = "OVERPLAYED ARTISTS",
                fontFamily = RxMonoFont,
                fontSize = 10.sp,
                fontWeight = FontWeight.Bold,
                letterSpacing = 1.sp,
                color = RxRedBright
            )
            Text(
                text = "${chips.size} · swipe, tap ×",
                fontFamily = RxMonoFont,
                fontSize = 9.sp,
                color = RxTextMuted
            )
        }
        Spacer(Modifier.height(6.dp))
        if (chips.isEmpty()) {
            Text(
                text = "No overplayed or blacklisted artists yet.",
                style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
            )
        } else {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .horizontalScroll(rememberScrollState()),
                horizontalArrangement = Arrangement.spacedBy(6.dp),
                verticalAlignment = Alignment.CenterVertically
            ) {
                chips.forEach { chip ->
                    val fg = if (chip.isBlacklisted) WeightZero else WeightModerate
                    val bg = if (chip.isBlacklisted) WeightZeroWash else WeightModerateWash
                    Row(
                        modifier = Modifier
                            .clip(RoundedCornerShape(3.dp))
                            .background(bg.copy(alpha = 0.88f))
                            .border(1.dp, fg.copy(alpha = 0.6f), RoundedCornerShape(3.dp))
                            .clickable { onRemoveArtist(chip.name, chip.isManual) }
                            .padding(horizontal = 7.dp, vertical = 4.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(5.dp)
                    ) {
                        Text(
                            text = chip.label,
                            fontFamily = RxMonoFont,
                            fontSize = 10.sp,
                            fontWeight = FontWeight.Bold,
                            color = fg,
                            maxLines = 1
                        )
                        RxIcons.CloseX(color = fg, size = 10.dp)
                    }
                }
            }
        }
        Spacer(Modifier.height(8.dp))
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            OutlinedTextField(
                value = artistDraft,
                onValueChange = { artistDraft = it },
                placeholder = { Text("Add artist…", color = RxTextMuted, fontSize = 12.sp) },
                singleLine = true,
                modifier = Modifier.weight(1f),
                textStyle = MaterialTheme.typography.bodySmall.copy(color = RxInk),
                shape = RoundedCornerShape(4.dp),
                colors = OutlinedTextFieldDefaults.colors(
                    focusedBorderColor = RxBorderStrong,
                    unfocusedBorderColor = RxBorder,
                    focusedTextColor = RxInk,
                    unfocusedTextColor = RxInk,
                    cursorColor = RxRed,
                    focusedContainerColor = RxCanvas.copy(alpha = 0.72f),
                    unfocusedContainerColor = RxCanvas.copy(alpha = 0.56f)
                )
            )
            RxSecondaryButton(
                text = "Add",
                onClick = {
                    val clean = artistDraft.trim()
                    if (clean.isNotEmpty()) {
                        onAddArtist(clean)
                        artistDraft = ""
                    }
                },
                enabled = artistDraft.trim().isNotEmpty(),
                modifier = Modifier.height(42.dp)
            )
        }
    }
}

@Composable
fun SourcePlaylistPickerDialog(
    available: List<PlaylistSummaryOption>,
    selected: List<String>,
    loading: Boolean,
    onDismiss: () -> Unit,
    onSave: (List<String>) -> Unit
) {
    var draft by remember(selected) { mutableStateOf(selected.toSet()) }
    AlertDialog(
        onDismissRequest = onDismiss,
        containerColor = RxSurface,
        titleContentColor = RxInk,
        textContentColor = RxInk,
        title = { Text("Select Source Playlists", style = MaterialTheme.typography.titleLarge) },
        text = {
            if (loading) {
                Box(modifier = Modifier.fillMaxWidth().height(120.dp), contentAlignment = Alignment.Center) {
                    CircularProgressIndicator(color = RxRed)
                }
            } else {
                LazyColumn(modifier = Modifier.height(340.dp)) {
                    items(available, key = { it.id }) { pl ->
                        val checked = draft.contains(pl.name)
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .clickable {
                                    draft = if (checked) draft - pl.name else draft + pl.name
                                }
                                .padding(vertical = 4.dp),
                            verticalAlignment = Alignment.CenterVertically
                        ) {
                            Checkbox(
                                checked = checked,
                                onCheckedChange = { c ->
                                    draft = if (c) draft + pl.name else draft - pl.name
                                },
                                colors = CheckboxDefaults.colors(
                                    checkedColor = RxRed,
                                    uncheckedColor = RxBorder,
                                    checkmarkColor = RxOnRed
                                )
                            )
                            Column(modifier = Modifier.weight(1f)) {
                                Text(pl.name, style = MaterialTheme.typography.titleSmall)
                                Text(
                                    text = if (pl.isSpecial) "Spotify special collection" else "${pl.trackCount} tracks",
                                    style = MaterialTheme.typography.bodySmall
                                )
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            TextButton(onClick = { onSave(draft.toList()) }) {
                Text("Save", color = RxRedBright, fontWeight = FontWeight.Bold)
            }
        },
        dismissButton = {
            TextButton(onClick = onDismiss) {
                Text("Cancel", color = RxTextSecondary)
            }
        }
    )
}
