package com.playlistrx.app.ui.home

import androidx.compose.animation.AnimatedVisibility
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
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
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
import com.playlistrx.app.ui.components.RxBadgePill
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.coverDrawableRes
import com.playlistrx.app.ui.components.formatRelativeTime
import com.playlistrx.app.ui.components.weightColors
import com.playlistrx.app.ui.theme.PharmacyIcons
import com.playlistrx.app.ui.theme.RxBorder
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
import com.playlistrx.app.updater.UpdateCheckResult
import com.playlistrx.app.worker.RefillScheduler

@Composable
fun HomeScreen(
    settings: AppSettings,
    cache: AppCacheState,
    processing: ProcessingProgress,
    isSyncing: Boolean,
    updateState: UpdateCheckResult,
    onDispenseNow: () -> Unit,
    onSyncNow: () -> Unit,
    onOpenPlaylist: (ManagedPlaylistRole) -> Unit,
    onOpenUpdates: () -> Unit
) {
    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        // Top header bar
        item {
            Row(
                modifier = Modifier.fillMaxWidth().padding(vertical = 4.dp),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    Box(
                        modifier = Modifier
                            .size(38.dp)
                            .clip(RoundedCornerShape(11.dp))
                            .background(RxRedWash)
                            .border(1.dp, RxRed.copy(alpha = 0.5f), RoundedCornerShape(11.dp)),
                        contentAlignment = Alignment.Center
                    ) {
                        PharmacyIcons.RxMonogram(color = RxRedBright, size = 22.dp)
                    }
                    Column {
                        Text(
                            text = "PlaylistRX",
                            style = MaterialTheme.typography.headlineMedium.copy(fontSize = 21.sp)
                        )
                        Text(
                            text = "Daily Music Prescription",
                            style = MaterialTheme.typography.labelSmall.copy(color = RxTextMuted)
                        )
                    }
                }
                Box(
                    modifier = Modifier
                        .clip(CircleShape)
                        .background(RxSurface)
                        .border(1.dp, RxBorder, CircleShape)
                        .clickable(enabled = !isSyncing && !processing.isRunning) { onSyncNow() }
                        .padding(horizontal = 12.dp, vertical = 8.dp)
                ) {
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(6.dp)
                    ) {
                        PharmacyIcons.RefreshArc(
                            color = if (isSyncing) RxRedBright else RxTextSecondary,
                            size = 15.dp
                        )
                        Text(
                            text = if (isSyncing) "Syncing…" else "Sync",
                            fontFamily = RxMonoFont,
                            fontSize = 11.sp,
                            fontWeight = FontWeight.SemiBold,
                            color = if (isSyncing) RxRedBright else RxCream
                        )
                    }
                }
            }
        }

        // Update available banner
        if (updateState is UpdateCheckResult.Available) {
            item {
                Surface(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clickable { onOpenUpdates() },
                    shape = RoundedCornerShape(14.dp),
                    color = RxRedWash,
                    border = BorderStroke(1.dp, RxRed.copy(alpha = 0.6f))
                ) {
                    Row(
                        modifier = Modifier.padding(14.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = "Update Available · v${updateState.remote.versionName}",
                                style = MaterialTheme.typography.titleSmall.copy(color = RxCream)
                            )
                            Text(
                                text = updateState.remote.releaseNotes.ifBlank { "Tap to download from GitHub" },
                                style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary),
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis
                            )
                        }
                        Spacer(Modifier.width(8.dp))
                        RxBadgePill("INSTALL", fg = RxCream, bg = RxRed)
                    }
                }
            }
        }

        // Cute Prescription Label Strip Card
        item {
            RxCard(accentBorder = true) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text(
                        text = "℞  PATIENT PRESCRIPTION",
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        fontWeight = FontWeight.Bold,
                        letterSpacing = 1.2.sp,
                        color = RxRedBright
                    )
                    Text(
                        text = "NO. ${cache.runHistory.size.coerceAtLeast(1).toString().padStart(4, '0')}",
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        color = RxTextMuted
                    )
                }

                Spacer(Modifier.height(10.dp))

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = cache.userProfile?.displayName ?: "Connected Spotify Listener",
                            style = MaterialTheme.typography.titleLarge,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                        Spacer(Modifier.height(2.dp))
                        val lastRun = cache.runHistory.firstOrNull { it.success }?.completedAtEpochMs
                            ?: cache.lastSyncEpochMs
                        Text(
                            text = "Last dispensed: ${formatRelativeTime(lastRun)}",
                            style = MaterialTheme.typography.bodySmall
                        )
                    }
                }

                Spacer(Modifier.height(12.dp))

                // Prescription label metric row
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(12.dp))
                        .background(RxCanvas)
                        .border(1.dp, RxBorder, RoundedCornerShape(12.dp))
                        .padding(horizontal = 12.dp, vertical = 10.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    RxLabelMeta(
                        label = "NEXT REFILL",
                        value = RefillScheduler.formatNextRunLabel(settings.schedule)
                    )
                    RxLabelMeta(
                        label = "MODIFIER",
                        value = "${WeightCalculator.trimNum(settings.global.weightModifier)}×"
                    )
                    RxLabelMeta(
                        label = "SOURCES",
                        value = "${settings.resolveFor(ManagedPlaylistRole.MASTER).playlistsToInclude.size} lists"
                    )
                }

                Spacer(Modifier.height(14.dp))

                AnimatedVisibility(visible = processing.isRunning) {
                    Column(modifier = Modifier.padding(bottom = 8.dp)) {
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
                                color = RxCream
                            )
                        }
                        Spacer(Modifier.height(4.dp))
                        Text(
                            text = processing.detail,
                            style = MaterialTheme.typography.bodySmall,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                        Spacer(Modifier.height(8.dp))
                        LinearProgressIndicator(
                            progress = { processing.percent.coerceIn(0.02f, 1f) },
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(6.dp)
                                .clip(CircleShape),
                            color = RxRedBright,
                            trackColor = RxSurfaceElevated
                        )
                    }
                }

                RxPrimaryButton(
                    text = if (processing.isRunning) "Dispensing Prescription…" else "Dispense Now",
                    onClick = onDispenseNow,
                    enabled = !processing.isRunning,
                    modifier = Modifier.fillMaxWidth()
                )
            }
        }

        // Section Header for the 3 generated playlists
        item {
            RxSectionHeader(
                title = "Your Prescribed Playlists",
                subtitle = "Tap any playlist to view songs, weights, and per-playlist overrides"
            )
        }

        // The 3 PlaylistRX playlists
        val roles = listOf(
            ManagedPlaylistRole.MASTER,
            ManagedPlaylistRole.RADIO,
            ManagedPlaylistRole.TOO_MUCH
        )
        items(roles.size) { idx ->
            val role = roles[idx]
            val snapshot = cache.snapshotFor(role)
            PlaylistPrescriptionCard(
                role = role,
                settings = settings,
                snapshot = snapshot,
                onClick = { onOpenPlaylist(role) }
            )
        }

        // Subtle safety footer
        item {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(vertical = 8.dp),
                horizontalArrangement = Arrangement.Center,
                verticalAlignment = Alignment.CenterVertically
            ) {
                PharmacyIcons.CrossBadge(color = RxTextMuted, size = 11.dp)
                Spacer(Modifier.width(6.dp))
                Text(
                    text = "Source playlists & Too Much tracks are strictly read-only",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                )
            }
        }
    }
}

@Composable
private fun RxLabelMeta(label: String, value: String) {
    Column {
        Text(
            text = label,
            fontFamily = RxMonoFont,
            fontSize = 9.sp,
            letterSpacing = 0.7.sp,
            color = RxTextMuted
        )
        Spacer(Modifier.height(2.dp))
        Text(
            text = value,
            fontFamily = RxMonoFont,
            fontSize = 12.sp,
            fontWeight = FontWeight.SemiBold,
            color = RxCream
        )
    }
}

@Composable
private fun PlaylistPrescriptionCard(
    role: ManagedPlaylistRole,
    settings: AppSettings,
    snapshot: PlaylistSnapshot?,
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
            if (settings.master.includeRadioInMaster) append(" · Radio mixed")
            append(" · ${WeightCalculator.trimNum(effective.weightModifier)}× mod")
        }
        ManagedPlaylistRole.RADIO -> buildString {
            append("${settings.radio.numberOfRadioArtists} artists × ${settings.radio.radioArtistSongs}")
            if (settings.radio.includeDiscoverWeeklyInRadio) append(" · DW")
        }
        ManagedPlaylistRole.TOO_MUCH -> {
            val blCount = snapshot?.artistFatigue?.count { it.isBlacklisted } ?: 0
            "Read-only input · $blCount blacklisted artists"
        }
    }

    val trackCount = snapshot?.tracks?.size ?: 0
    val avgWeight = snapshot?.averageWeight ?: 0f
    val (wFg, wBg) = weightColors(if (trackCount > 0) avgWeight else 10f, false)

    Surface(
        modifier = Modifier
            .fillMaxWidth()
            .clickable { onClick() },
        shape = RoundedCornerShape(16.dp),
        color = RxSurface,
        border = BorderStroke(1.dp, RxBorder)
    ) {
        Row(
            modifier = Modifier.padding(12.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Image(
                painter = painterResource(role.coverDrawableRes()),
                contentDescription = "$playlistName handmade cover",
                contentScale = ContentScale.Crop,
                modifier = Modifier
                    .size(72.dp)
                    .clip(RoundedCornerShape(12.dp))
                    .border(1.dp, RxBorder, RoundedCornerShape(12.dp))
            )
            Spacer(Modifier.width(14.dp))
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
                        RxBadgePill("$overridesCount OVR", fg = RxRedBright, bg = RxRedWash)
                    }
                }
                Spacer(Modifier.height(3.dp))
                Text(
                    text = summaryLine,
                    style = MaterialTheme.typography.bodySmall,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
                Spacer(Modifier.height(8.dp))
                Row(
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    RxBadgePill(
                        text = "$trackCount SONGS",
                        fg = RxCream,
                        bg = RxSurfaceElevated
                    )
                    if (trackCount > 0) {
                        RxBadgePill(
                            text = "AVG ${WeightCalculator.trimNum(avgWeight)}",
                            fg = wFg,
                            bg = wBg
                        )
                    }
                }
            }
            Spacer(Modifier.width(6.dp))
            PharmacyIcons.ChevronRight(color = RxTextMuted, size = 18.dp)
        }
    }
}
