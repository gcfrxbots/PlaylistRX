package com.playlistrx.app.ui.home

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Image
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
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
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistSnapshot
import com.playlistrx.app.domain.ProcessingProgress
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.ui.components.PaperContentEndPadding
import com.playlistrx.app.ui.components.PaperContentStartPadding
import com.playlistrx.app.ui.components.PaperFormBox
import com.playlistrx.app.ui.components.PaperLetterhead
import com.playlistrx.app.ui.components.PaperSectionRule
import com.playlistrx.app.ui.components.PaperSignatureFooter
import com.playlistrx.app.ui.components.PaperStamp
import com.playlistrx.app.ui.components.PaperTearDivider
import com.playlistrx.app.ui.components.RunHistoryLedgerRow
import com.playlistrx.app.ui.components.RxBadgeTag
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxScrollingPaperSheet
import com.playlistrx.app.ui.components.coverDrawableRes
import com.playlistrx.app.ui.playlist.CustomPlaylistDirectoryEntry
import com.playlistrx.app.ui.components.formatRelativeTime
import com.playlistrx.app.ui.components.weightColors
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderSubtle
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
import com.playlistrx.app.updater.UpdateUiState
import com.playlistrx.app.worker.RefillScheduler

@Composable
fun HomeScreen(
    settings: AppSettings,
    cache: AppCacheState,
    processing: ProcessingProgress,
    isSyncing: Boolean,
    updateState: UpdateUiState,
    onRunNow: () -> Unit,
    onSyncNow: () -> Unit,
    onOpenPlaylist: (ManagedPlaylistRole) -> Unit,
    onOpenCustomPlaylist: (String) -> Unit = {},
    onOpenUpdates: () -> Unit
) {
    val listState = rememberLazyListState()
    val padNo = cache.runHistory.size.coerceAtLeast(1).toString().padStart(4, '0')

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
            verticalArrangement = Arrangement.spacedBy(12.dp)
        ) {
            // Printed prescription-pad letterhead scrolling with the sheet
            item {
                PaperLetterhead(
                    title = "PlaylistRX",
                    subtitle = "Smart Spotify Shuffler",
                    stampCode = "NO. $padNo",
                    trailing = {
                        Box(
                            modifier = Modifier
                                .clip(RoundedCornerShape(4.dp))
                                .background(RxSurface.copy(alpha = 0.72f))
                                .border(1.dp, if (isSyncing) RxRed else RxBorder, RoundedCornerShape(4.dp))
                                .clickable(enabled = !isSyncing && !processing.isRunning) { onSyncNow() }
                                .padding(horizontal = 10.dp, vertical = 7.dp)
                        ) {
                            Row(
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(5.dp)
                            ) {
                                RxIcons.RefreshArc(
                                    color = if (isSyncing) RxRedBright else RxInk,
                                    size = 14.dp
                                )
                                Text(
                                    text = if (isSyncing) "Syncing…" else "Sync",
                                    fontFamily = RxMonoFont,
                                    fontSize = 11.sp,
                                    fontWeight = FontWeight.Bold,
                                    color = if (isSyncing) RxRedBright else RxInk
                                )
                            }
                        }
                    }
                )
            }

            // Update available slip
            val remoteApp = updateState.manifest?.app
            if (updateState.updateAvailable && !updateState.isDowngrade && remoteApp != null) {
                item {
                    Surface(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clickable { onOpenUpdates() },
                        shape = RoundedCornerShape(4.dp),
                        color = RxRedWash.copy(alpha = 0.72f),
                        border = BorderStroke(1.2.dp, RxRed)
                    ) {
                        Row(
                            modifier = Modifier.padding(12.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Column(modifier = Modifier.weight(1f)) {
                                Text(
                                    text = "Update Available · v${remoteApp.versionName}",
                                    style = MaterialTheme.typography.titleSmall
                                )
                                Text(
                                    text = remoteApp.notes.ifBlank { "Tap to download from GitHub" },
                                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary),
                                    maxLines = 1,
                                    overflow = TextOverflow.Ellipsis
                                )
                            }
                            Spacer(Modifier.width(8.dp))
                            RxBadgeTag("INSTALL", fg = RxOnRed, bg = RxRed)
                        }
                    }
                }
            }

            // Main printed PLAYLIST PAD form box with translucent wash so ruled lines show through
            item {
                PaperFormBox(accentBorder = true, fillAlpha = 0.48f) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Row(
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.spacedBy(6.dp)
                        ) {
                            RxIcons.RxMonogram(size = 16.dp)
                            Text(
                                text = "PLAYLIST PAD",
                                fontFamily = RxMonoFont,
                                fontSize = 10.sp,
                                fontWeight = FontWeight.Bold,
                                letterSpacing = 1.3.sp,
                                color = RxRedBright
                            )
                        }
                        PaperStamp(
                            text = "NO. $padNo",
                            color = RxRedBright,
                            bgColor = RxRedWash.copy(alpha = 0.4f),
                            rotationDeg = -2.5f
                        )
                    }

                    PaperTearDivider()

                    Column {
                        Text(
                            text = "ACCOUNT",
                            fontFamily = RxMonoFont,
                            fontSize = 9.sp,
                            letterSpacing = 0.9.sp,
                            color = RxTextMuted
                        )
                        Spacer(Modifier.height(2.dp))
                        Text(
                            text = cache.userProfile?.displayName ?: "Connected Spotify Account",
                            style = MaterialTheme.typography.titleLarge,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .padding(top = 3.dp, bottom = 4.dp)
                                .height(1.dp)
                                .background(RxBorder.copy(alpha = 0.35f))
                        )
                        val lastRun = cache.runHistory.firstOrNull { it.success }?.completedAtEpochMs
                            ?: cache.lastSyncEpochMs
                        Text(
                            text = "Last run: ${formatRelativeTime(lastRun)}",
                            style = MaterialTheme.typography.bodySmall
                        )
                    }

                    Spacer(Modifier.height(12.dp))

                    // Printed-form ledger cells with vertical ink dividers
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(3.dp))
                            .background(RxCanvas.copy(alpha = 0.62f))
                            .border(1.dp, RxBorder.copy(alpha = 0.85f), RoundedCornerShape(3.dp)),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        PadFormCell(
                            label = "NEXT RUN",
                            value = RefillScheduler.formatNextRunLabel(settings.schedule),
                            modifier = Modifier.weight(1.3f)
                        )
                        Box(
                            modifier = Modifier
                                .width(1.dp)
                                .height(46.dp)
                                .background(RxBorderSubtle)
                        )
                        PadFormCell(
                            label = "STRICTNESS",
                            value = "${WeightCalculator.trimNum(settings.global.weightModifier)}×",
                            modifier = Modifier.weight(0.85f)
                        )
                        Box(
                            modifier = Modifier
                                .width(1.dp)
                                .height(46.dp)
                                .background(RxBorderSubtle)
                        )
                        PadFormCell(
                            label = "SOURCES",
                            value = "${settings.resolveFor(ManagedPlaylistRole.MASTER).playlistsToInclude.size} lists",
                            modifier = Modifier.weight(0.8f)
                        )
                    }

                    Spacer(Modifier.height(14.dp))

                    AnimatedVisibility(visible = processing.isRunning) {
                        val animatedProgress by animateFloatAsState(
                            targetValue = processing.percent.coerceIn(0.02f, 1f),
                            label = "home_run_progress"
                        )
                        val latestLog = processing.logs.lastOrNull()
                        Column(modifier = Modifier.padding(bottom = 10.dp)) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween
                            ) {
                                Text(
                                    text = processing.stage,
                                    style = MaterialTheme.typography.titleSmall.copy(color = RxRedBright)
                                )
                                Text(
                                    text = "${(processing.percent * 100).toInt()}%",
                                    fontFamily = RxMonoFont,
                                    fontSize = 12.sp,
                                    color = RxInk
                                )
                            }
                            Spacer(Modifier.height(4.dp))
                            Text(
                                text = processing.detail,
                                style = MaterialTheme.typography.bodySmall,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis
                            )
                            if (!latestLog.isNullOrBlank() && !latestLog.endsWith(processing.detail)) {
                                Spacer(Modifier.height(2.dp))
                                Text(
                                    text = latestLog,
                                    fontFamily = RxMonoFont,
                                    fontSize = 9.sp,
                                    color = RxTextMuted,
                                    maxLines = 1,
                                    overflow = TextOverflow.Ellipsis
                                )
                            }
                            Spacer(Modifier.height(8.dp))
                            LinearProgressIndicator(
                                progress = { animatedProgress },
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .height(6.dp)
                                    .clip(CircleShape),
                                color = RxRed,
                                trackColor = RxSurfaceElevated
                            )
                        }
                    }

                    RxPrimaryButton(
                        text = if (processing.isRunning) "Running PlaylistRX…" else "Run Now",
                        onClick = onRunNow,
                        enabled = !processing.isRunning,
                        modifier = Modifier.fillMaxWidth()
                    )

                    Spacer(Modifier.height(10.dp))

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Box(
                            modifier = Modifier
                                .weight(1f)
                                .height(1.dp)
                                .background(RxBorderSubtle)
                        )
                        Spacer(Modifier.width(10.dp))
                        Text(
                            text = "READ-ONLY SOURCES",
                            fontFamily = RxMonoFont,
                            fontSize = 9.sp,
                            letterSpacing = 0.8.sp,
                            color = RxTextMuted
                        )
                    }
                }
            }

            // Section rule right on the ruled paper
            item {
                Spacer(Modifier.height(2.dp))
                PaperSectionRule(
                    title = "Your [RX] Playlists",
                    subtitle = "Tap any playlist to view songs, weights, and playlist-specific settings"
                )
            }

            // The 3 [RX] playlists sit directly inside the ruled paper lines (no heavy boxes)
            val roles = listOf(
                ManagedPlaylistRole.MASTER,
                ManagedPlaylistRole.RADIO,
                ManagedPlaylistRole.TOO_MUCH
            )
            items(roles.size) { idx ->
                val role = roles[idx]
                val snapshot = cache.snapshotFor(role)
                PlaylistRuledEntry(
                    indexLabel = "0${idx + 1}",
                    role = role,
                    settings = settings,
                    snapshot = snapshot,
                    showBottomDivider = idx < roles.lastIndex || settings.customPlaylists.isNotEmpty(),
                    onClick = { onOpenPlaylist(role) }
                )
            }

            if (settings.customPlaylists.isNotEmpty()) {
                items(settings.customPlaylists.size) { cIdx ->
                    val custom = settings.customPlaylists[cIdx]
                    CustomPlaylistDirectoryEntry(
                        indexLabel = (roles.size + cIdx + 1).toString().padStart(2, '0'),
                        custom = custom,
                        snapshot = cache.snapshotForCustom(custom.id),
                        showDivider = cIdx < settings.customPlaylists.lastIndex,
                        onClick = { onOpenCustomPlaylist(custom.id) }
                    )
                }
            }

            // Past 5 runs ledger on Home screen
            val recentRuns = cache.runHistory.take(5)
            item {
                Spacer(Modifier.height(4.dp))
                PaperSectionRule(
                    title = "Recent Runs",
                    subtitle = if (recentRuns.isEmpty()) "No runs recorded yet" else "Last ${recentRuns.size} of ${cache.runHistory.size} runs"
                )
            }

            if (recentRuns.isEmpty()) {
                item {
                    Text(
                        text = "Tap Run Now above to generate your [RX] playlists.",
                        style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted),
                        modifier = Modifier.padding(vertical = 6.dp)
                    )
                }
            } else {
                items(recentRuns.size, key = { idx -> "home_run_${recentRuns[idx].id}" }) { idx ->
                    RunHistoryLedgerRow(
                        record = recentRuns[idx],
                        showDivider = idx < recentRuns.lastIndex
                    )
                }
            }

            item {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(top = 6.dp),
                    horizontalArrangement = Arrangement.Center,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    RxIcons.MusicNote(color = RxTextMuted, size = 12.dp)
                    Spacer(Modifier.width(6.dp))
                    Text(
                        text = "Source playlists & Songs I Hear Too Much tracks are strictly read-only",
                        style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                    )
                }
                PaperSignatureFooter(
                    label = "READ-ONLY SOURCES",
                    formCode = "FORM PRX-01"
                )
            }
        }
    }
}

@Composable
private fun PadFormCell(label: String, value: String, modifier: Modifier = Modifier) {
    Column(modifier = modifier.padding(horizontal = 9.dp, vertical = 8.dp)) {
        Text(
            text = label,
            fontFamily = RxMonoFont,
            fontSize = 8.sp,
            letterSpacing = 0.7.sp,
            color = RxTextMuted
        )
        Spacer(Modifier.height(2.dp))
        Text(
            text = value,
            fontFamily = RxMonoFont,
            fontSize = 11.sp,
            fontWeight = FontWeight.SemiBold,
            color = RxInk,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis
        )
    }
}

@Composable
private fun PlaylistRuledEntry(
    indexLabel: String,
    role: ManagedPlaylistRole,
    settings: AppSettings,
    snapshot: PlaylistSnapshot?,
    showBottomDivider: Boolean,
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
                .padding(vertical = 8.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            // Line index printed softly inside the left edge of the ruled line
            Text(
                text = indexLabel,
                fontFamily = RxMonoFont,
                fontSize = 10.sp,
                fontWeight = FontWeight.Bold,
                color = RxTextMuted.copy(alpha = 0.72f),
                modifier = Modifier.width(20.dp)
            )

            // Postage-stamp framed playlist cover art with flat kraft drop shadow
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
                        .size(64.dp)
                        .clip(RoundedCornerShape(3.dp))
                        .border(1.dp, RxBorder, RoundedCornerShape(3.dp))
                )
            }

            Spacer(Modifier.width(12.dp))

            Column(modifier = Modifier.weight(1f)) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(6.dp)
                ) {
                    Text(
                        text = playlistName,
                        style = MaterialTheme.typography.titleMedium,
                        maxLines = 1,
                        overflow = TextOverflow.Ellipsis,
                        modifier = Modifier.weight(1f, fill = false)
                    )
                    if (overridesCount > 0) {
                        PaperStamp(
                            text = "$overridesCount OVR",
                            color = RxRedBright,
                            bgColor = RxRedWash.copy(alpha = 0.7f),
                            rotationDeg = -2.5f
                        )
                    }
                }
                Spacer(Modifier.height(3.dp))
                Text(
                    text = summaryLine,
                    style = MaterialTheme.typography.bodySmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
                Spacer(Modifier.height(7.dp))
                Row(
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    RxBadgeTag(text = "$trackCount SONGS", fg = RxInk, bg = RxSurfaceElevated)
                    if (trackCount > 0) {
                        RxBadgeTag(text = "AVG ${WeightCalculator.trimNum(avgWeight)}", fg = wFg, bg = wBg)
                    }
                    if (rejectedCount > 0) {
                        RxBadgeTag(text = "$rejectedCount REJ", fg = RxRedBright, bg = RxRedWash)
                    }
                }
            }
            Spacer(Modifier.width(4.dp))
            RxIcons.ChevronRight(color = RxTextMuted, size = 18.dp)
        }

        if (showBottomDivider) {
            PaperTearDivider(compact = true)
        }
    }
}
