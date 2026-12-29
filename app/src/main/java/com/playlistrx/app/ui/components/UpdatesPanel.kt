package com.playlistrx.app.ui.components

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxOnRed
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.updater.UpdateUiState
import java.util.Locale

/**
 * Shared rxdev-core-style updater panel used both on the pre-auth login sheet
 * and inside Settings. Always pulls from gcfrxbots/PlaylistRX with simple
 * Main / Dev channel buttons.
 */
@Composable
fun UpdatesPanel(
    state: UpdateUiState,
    onSelectBranch: (String) -> Unit,
    onCheckNow: () -> Unit,
    onToggleAutoCheck: (Boolean) -> Unit,
    onInstallUpdate: () -> Unit,
    onOpenUnknownSourcesSettings: () -> Unit,
    modifier: Modifier = Modifier
) {
    val activeDownload = state.downloadProgress
    val busy = state.checking || activeDownload != null
    val remote = state.manifest?.app
    val isMain = state.branch != "dev"

    Column(
        modifier = modifier.fillMaxWidth(),
        verticalArrangement = Arrangement.spacedBy(10.dp)
    ) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            RxSectionHeader(
                title = "App Updates",
                subtitle = "gcfrxbots/PlaylistRX · ${if (isMain) "Main" else "Dev"} channel",
                modifier = Modifier.weight(1f)
            )
            RxBadgeTag(
                text = when {
                    state.isDowngrade -> "OLDER"
                    state.updateAvailable -> "UPDATE"
                    remote != null -> "CURRENT"
                    else -> "v${state.installedVersionName}"
                },
                fg = when {
                    state.updateAvailable -> RxRedBright
                    remote != null -> WeightHealthy
                    else -> RxTextSecondary
                },
                bg = when {
                    state.updateAvailable -> RxRedWash
                    remote != null -> WeightHealthyWash
                    else -> RxSurfaceElevated
                }
            )
        }

        // Channel selector: just Main and Dev buttons styled like ink stamps!
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Button(
                onClick = { if (!isMain) onSelectBranch("main") },
                enabled = !busy,
                shape = RoundedCornerShape(4.dp),
                border = BorderStroke(1.2.dp, if (isMain) RxRed else RxBorder),
                colors = ButtonDefaults.buttonColors(
                    containerColor = if (isMain) RxRed else RxCanvas.copy(alpha = 0.65f),
                    contentColor = if (isMain) RxOnRed else RxInk,
                    disabledContainerColor = if (isMain) RxRed.copy(alpha = 0.6f) else RxSurfaceElevated,
                    disabledContentColor = if (isMain) RxOnRed else RxTextMuted
                ),
                modifier = Modifier.weight(1f).height(42.dp)
            ) {
                Text("Main", fontFamily = RxMonoFont, fontWeight = FontWeight.Bold, fontSize = 12.sp)
            }
            Button(
                onClick = { if (isMain) onSelectBranch("dev") },
                enabled = !busy,
                shape = RoundedCornerShape(4.dp),
                border = BorderStroke(1.2.dp, if (!isMain) RxBorderStrong else RxBorder),
                colors = ButtonDefaults.buttonColors(
                    containerColor = if (!isMain) RxInk else RxCanvas.copy(alpha = 0.65f),
                    contentColor = if (!isMain) RxOnRed else RxInk,
                    disabledContainerColor = if (!isMain) RxInk.copy(alpha = 0.6f) else RxSurfaceElevated,
                    disabledContentColor = if (!isMain) RxOnRed else RxTextMuted
                ),
                modifier = Modifier.weight(1f).height(42.dp)
            ) {
                Text("Dev", fontFamily = RxMonoFont, fontWeight = FontWeight.Bold, fontSize = 12.sp)
            }
        }

        // Check Now button
        OutlinedButton(
            onClick = onCheckNow,
            enabled = !busy,
            shape = RoundedCornerShape(4.dp),
            border = BorderStroke(1.dp, RxBorder),
            colors = ButtonDefaults.outlinedButtonColors(
                containerColor = RxCanvas.copy(alpha = 0.65f),
                contentColor = RxInk
            ),
            modifier = Modifier.fillMaxWidth().height(44.dp)
        ) {
            if (state.checking) {
                CircularProgressIndicator(
                    modifier = Modifier.size(16.dp),
                    strokeWidth = 2.dp,
                    color = RxRed
                )
                Spacer(Modifier.width(8.dp))
                Text("Checking GitHub…", color = RxInk, fontWeight = FontWeight.SemiBold)
            } else {
                Text("Check Now", color = RxInk, fontWeight = FontWeight.SemiBold)
            }
        }

        RxToggleRow(
            title = "Auto-check for updates",
            subtitle = "Last checked: ${formatRelativeTime(state.lastCheckedMs ?: 0L)}",
            checked = state.autoCheckEnabled,
            onCheckedChange = onToggleAutoCheck
        )

        if (activeDownload != null) {
            val fraction = if (activeDownload.totalBytes > 0L) {
                (activeDownload.downloadedBytes.toFloat() / activeDownload.totalBytes.toFloat()).coerceIn(0.02f, 1f)
            } else 0f
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .clip(RoundedCornerShape(8.dp))
                    .background(RxCanvas)
                    .border(1.dp, RxBorder, RoundedCornerShape(8.dp))
                    .padding(10.dp)
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text(
                        text = "Downloading ${activeDownload.label}",
                        style = MaterialTheme.typography.bodySmall.copy(color = RxInk, fontWeight = FontWeight.SemiBold)
                    )
                    Text(
                        text = if (activeDownload.totalBytes > 0L) {
                            "${formatByteSize(activeDownload.downloadedBytes)} / ${formatByteSize(activeDownload.totalBytes)}"
                        } else formatByteSize(activeDownload.downloadedBytes),
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        color = RxTextSecondary
                    )
                }
                Spacer(Modifier.height(6.dp))
                if (activeDownload.totalBytes > 0L) {
                    LinearProgressIndicator(
                        progress = { fraction },
                        modifier = Modifier.fillMaxWidth().height(6.dp).clip(CircleShape),
                        color = RxRed,
                        trackColor = RxSurfaceElevated
                    )
                } else {
                    LinearProgressIndicator(
                        modifier = Modifier.fillMaxWidth().height(6.dp).clip(CircleShape),
                        color = RxRed,
                        trackColor = RxSurfaceElevated
                    )
                }
            }
        }

        if (!state.statusMessage.isNullOrBlank()) {
            Text(
                text = state.statusMessage,
                style = MaterialTheme.typography.bodySmall.copy(color = WeightModerate, fontWeight = FontWeight.Medium)
            )
        }
        if (!state.lastError.isNullOrBlank()) {
            Text(
                text = state.lastError,
                style = MaterialTheme.typography.bodySmall.copy(color = WeightZero, fontWeight = FontWeight.Medium)
            )
        }

        // Release artifact ledger box
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .clip(RoundedCornerShape(4.dp))
                .background(RxCanvas.copy(alpha = 0.56f))
                .border(1.dp, if (state.updateAvailable) RxRed else RxBorder, RoundedCornerShape(4.dp))
                .padding(12.dp)
        ) {
            Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                Text(
                    text = buildString {
                        append("Installed: v${state.installedVersionName} (${state.installedVersionCode})")
                        if (remote != null) {
                            append(" · GitHub: v${remote.versionName} (${remote.versionCode})")
                        }
                    },
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    color = RxInk
                )
                if (remote != null) {
                    if (remote.notes.isNotBlank()) {
                        Text(
                            text = remote.notes,
                            style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
                        )
                    }
                    Text(
                        text = "SHA-256: ${remote.sha256.take(12)}… · ${formatByteSize(remote.sizeBytes)}",
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        color = RxTextMuted
                    )
                    if (state.needsUnknownSourcesPermission) {
                        OutlinedButton(
                            onClick = onOpenUnknownSourcesSettings,
                            shape = RoundedCornerShape(8.dp),
                            border = BorderStroke(1.dp, WeightModerate),
                            modifier = Modifier.fillMaxWidth()
                        ) {
                            Text(
                                "Allow 'Install Unknown Apps' Permission",
                                color = WeightModerate,
                                fontSize = 12.sp,
                                fontWeight = FontWeight.SemiBold
                            )
                        }
                    }
                    Button(
                        onClick = onInstallUpdate,
                        enabled = !busy,
                        shape = RoundedCornerShape(8.dp),
                        colors = ButtonDefaults.buttonColors(
                            containerColor = if (state.updateAvailable) RxRed else RxSurfaceElevated,
                            contentColor = if (state.updateAvailable) RxOnRed else RxInk
                        ),
                        modifier = Modifier.fillMaxWidth().height(46.dp)
                    ) {
                        Text(
                            text = when {
                                state.isDowngrade -> "Downgrade to v${remote.versionName} (${state.branch})"
                                state.updateAvailable -> "Download & Install Update"
                                else -> "Reinstall Latest APK"
                            },
                            fontWeight = FontWeight.Bold
                        )
                    }
                } else {
                    Text(
                        text = "Tap Check Now or choose Main / Dev to check Releases/manifest.json on GitHub.",
                        style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                    )
                }
            }
        }
    }
}

private fun formatByteSize(bytes: Long): String {
    if (bytes <= 0L) return "0 B"
    val kb = bytes / 1024.0
    val mb = kb / 1024.0
    return when {
        mb >= 1.0 -> String.format(Locale.US, "%.1f MB", mb)
        kb >= 1.0 -> String.format(Locale.US, "%.0f KB", kb)
        else -> "$bytes B"
    }
}
