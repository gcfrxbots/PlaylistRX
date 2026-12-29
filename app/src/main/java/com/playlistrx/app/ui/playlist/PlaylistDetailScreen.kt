package com.playlistrx.app.ui.playlist

import android.content.Intent
import android.net.Uri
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
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.CircleShape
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
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.ArtistFatigueEntry
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistOverrideConfig
import com.playlistrx.app.domain.PlaylistSnapshot
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.domain.PlaylistTrackEntry
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.ui.components.OverrideToggleHeader
import com.playlistrx.app.ui.components.RxBadgePill
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxEditableChipList
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.RxSliderRow
import com.playlistrx.app.ui.components.RxToggleRow
import com.playlistrx.app.ui.components.WeightCapsuleBadge
import com.playlistrx.app.ui.components.coverDrawableRes
import com.playlistrx.app.ui.components.formatRelativeTime
import com.playlistrx.app.ui.components.weightColors
import com.playlistrx.app.ui.theme.PharmacyIcons
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightModerateWash
import com.playlistrx.app.ui.theme.WeightOverdose
import com.playlistrx.app.ui.theme.WeightOverdoseWash
import kotlin.math.roundToInt

private enum class TrackSortMode(val label: String) {
    PLAYLIST_ORDER("Order"),
    LOWEST_WEIGHT("Lowest Wt"),
    HIGHEST_WEIGHT("Highest Wt")
}

@OptIn(ExperimentalMaterial3Api::class, ExperimentalLayoutApi::class)
@Composable
fun PlaylistDetailScreen(
    role: ManagedPlaylistRole,
    settings: AppSettings,
    snapshot: PlaylistSnapshot?,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onBack: () -> Unit,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onRunPrescription: () -> Unit
) {
    val context = LocalContext.current
    var selectedTab by remember { mutableIntStateOf(0) } // 0 = Songs, 1 = Settings
    var searchQuery by remember { mutableStateOf("") }
    var sortMode by remember { mutableStateOf(TrackSortMode.PLAYLIST_ORDER) }
    var selectedEntry by remember { mutableStateOf<PlaylistTrackEntry?>(null) }
    var showSourcePicker by remember { mutableStateOf(false) }

    val playlistName = settings.global.playlistNameFor(role)
    val tracks = snapshot?.tracks.orEmpty()
    val filteredTracks = remember(tracks, searchQuery, sortMode) {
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

    Column(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas)
    ) {
        // Top header
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 12.dp, vertical = 10.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Box(
                modifier = Modifier
                    .size(40.dp)
                    .clip(CircleShape)
                    .clickable { onBack() },
                contentAlignment = Alignment.Center
            ) {
                PharmacyIcons.BackArrow(color = RxCream, size = 22.dp)
            }
            Spacer(Modifier.width(6.dp))
            Text(
                text = playlistName,
                style = MaterialTheme.typography.titleLarge,
                maxLines = 1,
                overflow = TextOverflow.Ellipsis,
                modifier = Modifier.weight(1f)
            )
            snapshot?.playlistId?.let { pid ->
                RxBadgePill(
                    text = "OPEN",
                    fg = RxCream,
                    bg = RxSurfaceElevated,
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

        // Playlist hero strip
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 16.dp, vertical = 4.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Image(
                painter = painterResource(role.coverDrawableRes()),
                contentDescription = playlistName,
                contentScale = ContentScale.Crop,
                modifier = Modifier
                    .size(84.dp)
                    .clip(RoundedCornerShape(14.dp))
                    .border(1.dp, RxBorderStrong, RoundedCornerShape(14.dp))
            )
            Spacer(Modifier.width(14.dp))
            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = "${tracks.size} songs · Avg wt ${WeightCalculator.trimNum(snapshot?.averageWeight ?: 0f)}",
                    style = MaterialTheme.typography.titleSmall
                )
                Spacer(Modifier.height(3.dp))
                Text(
                    text = if ((snapshot?.lastUpdatedEpochMs ?: 0L) > 0L) {
                        "Updated ${formatRelativeTime(snapshot!!.lastUpdatedEpochMs)}"
                    } else "Not synced yet",
                    style = MaterialTheme.typography.bodySmall
                )
                if (role == ManagedPlaylistRole.TOO_MUCH) {
                    Spacer(Modifier.height(6.dp))
                    RxBadgePill("READ-ONLY INPUT · EDIT IN SPOTIFY", fg = WeightModerate, bg = WeightModerateWash)
                }
            }
        }

        Spacer(Modifier.height(12.dp))

        // Segmented Songs / Settings Tabs
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 16.dp)
                .clip(RoundedCornerShape(12.dp))
                .background(RxSurface)
                .border(1.dp, RxBorder, RoundedCornerShape(12.dp))
                .padding(4.dp)
        ) {
            listOf("Songs (${tracks.size})", "Settings & Overrides").forEachIndexed { idx, label ->
                val active = selectedTab == idx
                Box(
                    modifier = Modifier
                        .weight(1f)
                        .clip(RoundedCornerShape(9.dp))
                        .background(if (active) RxRed else RxSurface)
                        .clickable { selectedTab = idx }
                        .padding(vertical = 9.dp),
                    contentAlignment = Alignment.Center
                ) {
                    Text(
                        text = label,
                        style = MaterialTheme.typography.labelLarge.copy(
                            fontSize = 13.sp,
                            color = if (active) RxCream else RxTextSecondary
                        )
                    )
                }
            }
        }

        Spacer(Modifier.height(10.dp))

        if (selectedTab == 0) {
            // SONGS TAB
            LazyColumn(
                modifier = Modifier.fillMaxSize(),
                contentPadding = PaddingValues(horizontal = 16.dp, vertical = 6.dp),
                verticalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                // Artist fatigue summary for Songs I Hear Too Much
                if (role == ManagedPlaylistRole.TOO_MUCH && !snapshot?.artistFatigue.isNullOrEmpty()) {
                    item {
                        ArtistFatigueCard(snapshot!!.artistFatigue)
                    }
                }

                // Search + sort bar
                item {
                    OutlinedTextField(
                        value = searchQuery,
                        onValueChange = { searchQuery = it },
                        placeholder = { Text("Filter songs or artists…", color = RxTextMuted, fontSize = 13.sp) },
                        leadingIcon = { PharmacyIcons.SearchGlass(color = RxTextMuted, size = 16.dp) },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        shape = RoundedCornerShape(12.dp),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxRedBright,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxCream,
                            unfocusedTextColor = RxCream,
                            cursorColor = RxRedBright,
                            focusedContainerColor = RxSurface,
                            unfocusedContainerColor = RxSurface
                        )
                    )
                    Spacer(Modifier.height(8.dp))
                    FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        TrackSortMode.entries.forEach { mode ->
                            val selected = sortMode == mode
                            Box(
                                modifier = Modifier
                                    .clip(CircleShape)
                                    .background(if (selected) RxRedWash else RxSurface)
                                    .border(
                                        1.dp,
                                        if (selected) RxRedBright.copy(alpha = 0.6f) else RxBorder,
                                        CircleShape
                                    )
                                    .clickable { sortMode = mode }
                                    .padding(horizontal = 12.dp, vertical = 6.dp)
                            ) {
                                Text(
                                    text = mode.label,
                                    fontFamily = RxMonoFont,
                                    fontSize = 11.sp,
                                    color = if (selected) RxRedBright else RxTextSecondary
                                )
                            }
                        }
                    }
                }

                if (filteredTracks.isEmpty()) {
                    item {
                        RxCard {
                            Text(
                                text = if (tracks.isEmpty()) "No songs synced yet" else "No matches for '$searchQuery'",
                                style = MaterialTheme.typography.titleMedium
                            )
                            Spacer(Modifier.height(4.dp))
                            Text(
                                text = if (tracks.isEmpty()) {
                                    "Tap Dispense Now from Home to generate this playlist and calculate every song's weight."
                                } else {
                                    "Try clearing your search filter."
                                },
                                style = MaterialTheme.typography.bodySmall
                            )
                            if (tracks.isEmpty()) {
                                Spacer(Modifier.height(12.dp))
                                RxSecondaryButton(text = "Dispense Now", onClick = onRunPrescription)
                            }
                        }
                    }
                } else {
                    items(filteredTracks, key = { "${it.track.id}_${it.occurrences}_${filteredTracks.indexOf(it)}" }) { entry ->
                        TrackWeightRow(
                            entry = entry,
                            showOccurrences = role == ManagedPlaylistRole.TOO_MUCH || entry.occurrences > 1,
                            onClick = { selectedEntry = entry }
                        )
                    }
                }
            }
        } else {
            // SETTINGS & OVERRIDES TAB
            LazyColumn(
                modifier = Modifier.fillMaxSize(),
                contentPadding = PaddingValues(horizontal = 16.dp, vertical = 8.dp),
                verticalArrangement = Arrangement.spacedBy(12.dp)
            ) {
                when (role) {
                    ManagedPlaylistRole.MASTER -> {
                        item {
                            RxCard {
                                RxSectionHeader("Master Settings")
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
                                    subtitle = "Maximum tracks from your playlists before Radio is shuffled in."
                                )
                                RxDivider()
                                RxToggleRow(
                                    title = "Include Radio in Master",
                                    subtitle = "Mix newly discovered [RX] Radio songs into [RX] Master.",
                                    checked = settings.master.includeRadioInMaster,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(master = it.master.copy(includeRadioInMaster = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Shuffle Final Order",
                                    subtitle = "Randomize track order before uploading to Spotify.",
                                    checked = settings.master.shuffleMaster,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(master = it.master.copy(shuffleMaster = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Apply Excluded Title Words",
                                    subtitle = "Filter out titles containing excluded words (e.g. Live).",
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
                            RxCard {
                                RxSectionHeader("Radio Settings")
                                Spacer(Modifier.height(10.dp))
                                RxSliderRow(
                                    title = "Number of Seed Artists",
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
                                    subtitle = "Skip songs you already hear too much in Radio picks.",
                                    checked = settings.radio.removeRadioSongsByWeight,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(radio = it.radio.copy(removeRadioSongsByWeight = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Include Discover Weekly",
                                    subtitle = "Shuffle your Discover Weekly into [RX] Radio if available.",
                                    checked = settings.radio.includeDiscoverWeeklyInRadio,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(radio = it.radio.copy(includeDiscoverWeeklyInRadio = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Apply Artist Too Much Penalty",
                                    subtitle = "Off by default to match PlaylistRX.py Radio behavior.",
                                    checked = settings.radio.applyArtistTooMuchPenalty,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(radio = it.radio.copy(applyArtistTooMuchPenalty = c)) }
                                    }
                                )
                                RxToggleRow(
                                    title = "Apply Excluded Title Words",
                                    subtitle = "Skip Live, Commentary, Documentary, etc.",
                                    checked = settings.radio.applyExcludedWords,
                                    onCheckedChange = { c ->
                                        onUpdateSettings { it.copy(radio = it.radio.copy(applyExcludedWords = c)) }
                                    }
                                )
                                Spacer(Modifier.height(6.dp))
                                OutlinedTextField(
                                    value = settings.radio.artistTopTracksMarket,
                                    onValueChange = { m ->
                                        onUpdateSettings {
                                            it.copy(radio = it.radio.copy(artistTopTracksMarket = m.uppercase().take(2)))
                                        }
                                    },
                                    label = { Text("Top Tracks Market (ISO code)", fontSize = 12.sp) },
                                    singleLine = true,
                                    modifier = Modifier.fillMaxWidth(),
                                    shape = RoundedCornerShape(12.dp),
                                    colors = OutlinedTextFieldDefaults.colors(
                                        focusedBorderColor = RxRedBright,
                                        unfocusedBorderColor = RxBorderStrong,
                                        focusedTextColor = RxCream,
                                        unfocusedTextColor = RxCream,
                                        focusedContainerColor = RxCanvas,
                                        unfocusedContainerColor = RxCanvas
                                    )
                                )
                            }
                        }
                    }
                    ManagedPlaylistRole.TOO_MUCH -> {
                        item {
                            RxCard(accentBorder = true) {
                                RxSectionHeader("How Too Much Works")
                                Spacer(Modifier.height(6.dp))
                                Text(
                                    text = "PlaylistRX NEVER adds or removes songs from $playlistName. " +
                                        "Add songs to it inside Spotify (add a song 2× or 3× for a stronger penalty). " +
                                        "Adjust penalties in the Dosage tab, or override global weights below for previewing.",
                                    style = MaterialTheme.typography.bodyMedium
                                )
                            }
                        }
                    }
                }

                // Shared Global Overrides Section
                item {
                    val overrides = when (role) {
                        ManagedPlaylistRole.MASTER -> settings.master.overrides
                        ManagedPlaylistRole.RADIO -> settings.radio.overrides
                        ManagedPlaylistRole.TOO_MUCH -> settings.tooMuch.overrides
                    }
                    fun saveOverrides(newOvr: PlaylistOverrideConfig) {
                        onUpdateSettings {
                            when (role) {
                                ManagedPlaylistRole.MASTER -> it.copy(master = it.master.copy(overrides = newOvr))
                                ManagedPlaylistRole.RADIO -> it.copy(radio = it.radio.copy(overrides = newOvr))
                                ManagedPlaylistRole.TOO_MUCH -> it.copy(tooMuch = it.tooMuch.copy(overrides = newOvr))
                            }
                        }
                    }

                    RxCard {
                        RxSectionHeader(
                            title = "Global Setting Overrides",
                            subtitle = "Toggle any rule to customize it only for ${role.shortTitle}"
                        )
                        Spacer(Modifier.height(8.dp))

                        // 1. Weight Modifier override
                        OverrideToggleHeader(
                            label = "Weight Modifier",
                            inheritedSummary = "${WeightCalculator.trimNum(settings.global.weightModifier)}×",
                            isOverridden = overrides.weightModifierOverride != null,
                            onToggleOverride = { on ->
                                saveOverrides(
                                    overrides.copy(
                                        weightModifierOverride = if (on) settings.global.weightModifier else null
                                    )
                                )
                            }
                        )
                        if (overrides.weightModifierOverride != null) {
                            RxSliderRow(
                                title = "Custom Modifier",
                                valueText = "${WeightCalculator.trimNum(overrides.weightModifierOverride)}×",
                                value = overrides.weightModifierOverride,
                                valueRange = 0f..3f,
                                onValueChange = { v ->
                                    saveOverrides(
                                        overrides.copy(weightModifierOverride = WeightCalculator.roundTenth(v))
                                    )
                                }
                            )
                        }

                        RxDivider()

                        // 2. Artist I Hear Too Much override
                        OverrideToggleHeader(
                            label = "Artist Fatigue Penalty",
                            inheritedSummary = if (settings.global.artistIHearTooMuchEnabled) "On" else "Off",
                            isOverridden = overrides.artistIHearTooMuchOverride != null,
                            onToggleOverride = { on ->
                                saveOverrides(
                                    overrides.copy(
                                        artistIHearTooMuchOverride = if (on) settings.global.artistIHearTooMuchEnabled else null
                                    )
                                )
                            }
                        )
                        if (overrides.artistIHearTooMuchOverride != null) {
                            RxToggleRow(
                                title = "Enable for ${role.shortTitle}",
                                checked = overrides.artistIHearTooMuchOverride,
                                onCheckedChange = { c ->
                                    saveOverrides(overrides.copy(artistIHearTooMuchOverride = c))
                                }
                            )
                        }

                        RxDivider()

                        // 3. Artist Blacklist override
                        OverrideToggleHeader(
                            label = "Artist Blacklist",
                            inheritedSummary = if (settings.global.artistBlacklistEnabled) "On" else "Off",
                            isOverridden = overrides.artistBlacklistOverride != null,
                            onToggleOverride = { on ->
                                saveOverrides(
                                    overrides.copy(
                                        artistBlacklistOverride = if (on) settings.global.artistBlacklistEnabled else null
                                    )
                                )
                            }
                        )
                        if (overrides.artistBlacklistOverride != null) {
                            RxToggleRow(
                                title = "Blacklist enabled for ${role.shortTitle}",
                                checked = overrides.artistBlacklistOverride,
                                onCheckedChange = { c ->
                                    saveOverrides(overrides.copy(artistBlacklistOverride = c))
                                }
                            )
                        }

                        RxDivider()

                        // 4. Manual Artist Blacklist override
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
                        if (overrides.manualArtistBlacklistOverride != null) {
                            RxEditableChipList(
                                title = "Custom Blacklisted Artists",
                                items = overrides.manualArtistBlacklistOverride,
                                placeholder = "Artist name…",
                                onAdd = { a ->
                                    val updated = (overrides.manualArtistBlacklistOverride + a).distinct()
                                    saveOverrides(overrides.copy(manualArtistBlacklistOverride = updated))
                                },
                                onRemove = { a ->
                                    saveOverrides(
                                        overrides.copy(
                                            manualArtistBlacklistOverride = overrides.manualArtistBlacklistOverride - a
                                        )
                                    )
                                }
                            )
                        }

                        RxDivider()

                        // 5. Excluded Words override
                        OverrideToggleHeader(
                            label = "Excluded Title Words",
                            inheritedSummary = "${settings.global.excludedWords.size} words",
                            isOverridden = overrides.excludedWordsOverride != null,
                            onToggleOverride = { on ->
                                saveOverrides(
                                    overrides.copy(
                                        excludedWordsOverride = if (on) settings.global.excludedWords else null
                                    )
                                )
                            }
                        )
                        if (overrides.excludedWordsOverride != null) {
                            RxEditableChipList(
                                title = "Custom Excluded Words",
                                items = overrides.excludedWordsOverride,
                                placeholder = "Word (e.g. Live)…",
                                onAdd = { w ->
                                    val updated = (overrides.excludedWordsOverride + w).distinct()
                                    saveOverrides(overrides.copy(excludedWordsOverride = updated))
                                },
                                onRemove = { w ->
                                    saveOverrides(overrides.copy(excludedWordsOverride = overrides.excludedWordsOverride - w))
                                }
                            )
                        }

                        RxDivider()

                        // 6. Custom Weighting Formula override
                        OverrideToggleHeader(
                            label = "Custom Dosage / Weighting Rules",
                            inheritedSummary = "Global formula",
                            isOverridden = overrides.weightingOverride != null,
                            onToggleOverride = { on ->
                                saveOverrides(
                                    overrides.copy(
                                        weightingOverride = if (on) settings.global.weighting else null
                                    )
                                )
                            }
                        )
                        overrides.weightingOverride?.let { w ->
                            RxSliderRow(
                                title = "Too Much (1×) Penalty",
                                valueText = "-${WeightCalculator.trimNum(w.tooMuchOncePenalty)}",
                                value = w.tooMuchOncePenalty,
                                valueRange = 0f..10f,
                                onValueChange = { v ->
                                    saveOverrides(
                                        overrides.copy(
                                            weightingOverride = w.copy(tooMuchOncePenalty = WeightCalculator.roundTenth(v))
                                        )
                                    )
                                }
                            )
                            RxSliderRow(
                                title = "Too Much (2×) Penalty",
                                valueText = "-${WeightCalculator.trimNum(w.tooMuchTwicePenalty)}",
                                value = w.tooMuchTwicePenalty,
                                valueRange = 0f..10f,
                                onValueChange = { v ->
                                    saveOverrides(
                                        overrides.copy(
                                            weightingOverride = w.copy(tooMuchTwicePenalty = WeightCalculator.roundTenth(v))
                                        )
                                    )
                                }
                            )
                            RxSliderRow(
                                title = "Blacklist Artist Threshold",
                                valueText = "${w.artistBlacklistMinSongs} songs",
                                value = w.artistBlacklistMinSongs.toFloat(),
                                valueRange = 3f..25f,
                                onValueChange = { v ->
                                    saveOverrides(
                                        overrides.copy(
                                            weightingOverride = w.copy(artistBlacklistMinSongs = v.roundToInt())
                                        )
                                    )
                                }
                            )
                        }
                    }
                }
            }
        }
    }

    // Weight Breakdown Bottom Sheet
    selectedEntry?.let { entry ->
        ModalBottomSheet(
            onDismissRequest = { selectedEntry = null },
            containerColor = RxSurfaceElevated,
            contentColor = RxCream
        ) {
            WeightBreakdownSheet(entry)
        }
    }

    // Master source playlists override picker dialog
    if (showSourcePicker) {
        SourcePlaylistPickerDialog(
            available = availablePlaylists,
            selected = settings.master.playlistsToIncludeOverride ?: settings.global.playlistsToInclude,
            loading = loadingPlaylists,
            onDismiss = { showSourcePicker = false },
            onSave = { picked ->
                onUpdateSettings {
                    it.copy(master = it.master.copy(playlistsToIncludeOverride = picked))
                }
                showSourcePicker = false
            }
        )
    }
}

@Composable
private fun TrackWeightRow(
    entry: PlaylistTrackEntry,
    showOccurrences: Boolean,
    onClick: () -> Unit
) {
    Surface(
        modifier = Modifier
            .fillMaxWidth()
            .clickable { onClick() },
        shape = RoundedCornerShape(12.dp),
        color = RxSurface,
        border = BorderStroke(1.dp, RxBorder)
    ) {
        Row(
            modifier = Modifier.padding(10.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Box(
                modifier = Modifier
                    .size(44.dp)
                    .clip(RoundedCornerShape(8.dp))
                    .background(RxSurfaceElevated),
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
                    PharmacyIcons.CapsulePill(color = RxTextMuted, size = 20.dp)
                }
            }
            Spacer(Modifier.width(12.dp))
            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = entry.track.name,
                    style = MaterialTheme.typography.titleSmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
                Spacer(Modifier.height(2.dp))
                Text(
                    text = entry.track.artistName,
                    style = MaterialTheme.typography.bodySmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
            }
            if (showOccurrences && entry.occurrences > 1) {
                RxBadgePill(
                    text = "${entry.occurrences}×",
                    fg = WeightModerate,
                    bg = WeightModerateWash,
                    modifier = Modifier.padding(end = 6.dp)
                )
            }
            WeightCapsuleBadge(entry.evaluation)
        }
    }
}

@Composable
private fun WeightBreakdownSheet(entry: PlaylistTrackEntry) {
    val eval = entry.evaluation
    val (fg, bg) = weightColors(eval.finalWeight, eval.isBlacklisted)
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .padding(horizontal = 20.dp, vertical = 10.dp)
            .padding(bottom = 28.dp)
    ) {
        Text(
            text = "℞  DOSAGE BREAKDOWN",
            fontFamily = RxMonoFont,
            fontSize = 10.sp,
            fontWeight = FontWeight.Bold,
            letterSpacing = 1.2.sp,
            color = RxRedBright
        )
        Spacer(Modifier.height(8.dp))
        Text(text = entry.track.name, style = MaterialTheme.typography.titleLarge)
        Text(text = entry.track.artistName, style = MaterialTheme.typography.bodyMedium)
        Spacer(Modifier.height(14.dp))

        Row(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(14.dp))
                .background(bg)
                .border(1.dp, fg.copy(alpha = 0.45f), RoundedCornerShape(14.dp))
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
                    text = if (eval.isBlacklisted) "Excluded from RX playlists"
                    else "${(eval.inclusionProbability * 100).roundToInt()}% inclusion chance",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxCream)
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
            Text("Base weight", style = MaterialTheme.typography.bodyMedium)
            Text(
                WeightCalculator.trimNum(eval.baseWeight),
                fontFamily = RxMonoFont,
                fontSize = 13.sp,
                color = RxCream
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
                    color = WeightOverdose
                )
            }
        }
        if (eval.breakdown.isEmpty()) {
            Spacer(Modifier.height(6.dp))
            Text(
                text = "No penalties applied — full healthy rotation weight.",
                style = MaterialTheme.typography.bodySmall
            )
        }
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
private fun ArtistFatigueCard(fatigue: List<ArtistFatigueEntry>) {
    val flagged = fatigue.filter { it.isBlacklisted || it.appliedPenalty > 0f }.take(12)
    if (flagged.isEmpty()) return
    RxCard {
        RxSectionHeader("Artist Fatigue Summary", "${flagged.size} artists penalized or blacklisted")
        Spacer(Modifier.height(8.dp))
        FlowRow(
            horizontalArrangement = Arrangement.spacedBy(8.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            flagged.forEach { item ->
                val fg = if (item.isBlacklisted) WeightOverdose else WeightModerate
                val bg = if (item.isBlacklisted) WeightOverdoseWash else WeightModerateWash
                val label = if (item.isBlacklisted) {
                    "${item.artistName} (${item.tooMuchSongCount}) BLK"
                } else {
                    "${item.artistName} (${item.tooMuchSongCount}) -${WeightCalculator.trimNum(item.appliedPenalty)}"
                }
                RxBadgePill(text = label, fg = fg, bg = bg)
            }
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
        containerColor = RxSurfaceElevated,
        titleContentColor = RxCream,
        textContentColor = RxCream,
        title = { Text("Select Source Playlists", style = MaterialTheme.typography.titleLarge) },
        text = {
            if (loading) {
                Box(modifier = Modifier.fillMaxWidth().height(120.dp), contentAlignment = Alignment.Center) {
                    CircularProgressIndicator(color = RxRedBright)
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
                                    uncheckedColor = RxBorderStrong,
                                    checkmarkColor = RxCream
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
