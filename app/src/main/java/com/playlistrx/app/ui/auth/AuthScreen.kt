package com.playlistrx.app.ui.auth

import android.content.Intent
import android.net.Uri
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.ModalBottomSheet
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Surface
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
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.BuildConfig
import com.playlistrx.app.ui.components.PaperContentEndPadding
import com.playlistrx.app.ui.components.PaperContentStartPadding
import com.playlistrx.app.ui.components.PaperFormBox
import com.playlistrx.app.ui.components.PaperLetterhead
import com.playlistrx.app.ui.components.PaperSignatureFooter
import com.playlistrx.app.ui.components.PaperStamp
import com.playlistrx.app.ui.components.PaperTearDivider
import com.playlistrx.app.ui.components.RxBadgeTag
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxScrollingPaperSheet
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.UpdatesPanel
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxIcons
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
import com.playlistrx.app.updater.UpdateUiState

private val CLIENT_ID_HEX_REGEX = Regex("^[a-fA-F0-9]{32}$")

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun AuthScreen(
    initialClientId: String,
    initialRedirectUri: String,
    isBusy: Boolean,
    errorMessage: String?,
    updateState: UpdateUiState,
    onSelectUpdateBranch: (String) -> Unit,
    onCheckUpdates: () -> Unit,
    onToggleAutoCheck: (Boolean) -> Unit,
    onInstallUpdate: () -> Unit,
    onOpenUnknownSourcesSettings: () -> Unit,
    onImportJson: (String) -> Boolean,
    onConnectClick: (clientId: String, redirectUri: String) -> Unit,
    onDismissError: () -> Unit
) {
    var clientId by remember(initialClientId) { mutableStateOf(initialClientId) }
    var redirectUri by remember(initialRedirectUri) { mutableStateOf(initialRedirectUri) }
    var showGuide by remember(initialClientId) { mutableStateOf(initialClientId.isBlank()) }
    var showTroubleshooting by remember { mutableStateOf(false) }
    var showAdvancedRedirect by remember { mutableStateOf(false) }
    var showUpdatesSheet by remember { mutableStateOf(false) }
    var showImportDialog by remember { mutableStateOf(false) }
    var importDraft by remember { mutableStateOf("") }
    var copiedRedirect by remember { mutableStateOf(false) }

    val clipboard = LocalClipboardManager.current
    val context = LocalContext.current

    val trimmedClientId = clientId.trim()
    val looksValidClientId = CLIENT_ID_HEX_REGEX.matches(trimmedClientId)
    val hasPendingUpdate = updateState.updateAvailable && !updateState.isDowngrade

    val scrollState = rememberScrollState()

    RxScrollingPaperSheet(scrollState = scrollState) {
    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(scrollState)
            .padding(
                start = PaperContentStartPadding,
                end = PaperContentEndPadding,
                top = 12.dp,
                bottom = 18.dp
            ),
        horizontalAlignment = Alignment.CenterHorizontally
    ) {
        // Printed prescription-pad letterhead with pre-auth Updates button
        PaperLetterhead(
            title = "PlaylistRX",
            subtitle = "v${BuildConfig.VERSION_NAME} · Setup Sheet",
            stampCode = "SETUP",
            showMonogram = false,
            trailing = {
                Surface(
                    modifier = Modifier.clickable { showUpdatesSheet = true },
                    shape = RoundedCornerShape(4.dp),
                    color = if (hasPendingUpdate) RxRedWash.copy(alpha = 0.85f) else RxSurface.copy(alpha = 0.72f),
                    border = BorderStroke(1.dp, if (hasPendingUpdate) RxRed else RxBorder)
                ) {
                    Row(
                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 7.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(5.dp)
                    ) {
                        RxIcons.MixerSliders(
                            color = if (hasPendingUpdate) RxRedBright else RxInk,
                            size = 15.dp
                        )
                        Text(
                            text = if (hasPendingUpdate) "Update Ready" else "Updates",
                            fontFamily = RxMonoFont,
                            fontSize = 11.sp,
                            fontWeight = FontWeight.Bold,
                            color = if (hasPendingUpdate) RxRedBright else RxInk
                        )
                        if (hasPendingUpdate) {
                            Box(
                                modifier = Modifier
                                    .size(7.dp)
                                    .clip(CircleShape)
                                    .background(RxRed)
                            )
                        }
                    }
                }
            }
        )

        Spacer(Modifier.height(14.dp))

        // Programmatic PRx Monogram Emblem framed like a printed seal
        Box(
            modifier = Modifier
                .size(104.dp)
                .clip(RoundedCornerShape(16.dp))
                .background(RxSurface.copy(alpha = 0.76f))
                .border(1.dp, RxBorder, RoundedCornerShape(16.dp)),
            contentAlignment = Alignment.Center
        ) {
            RxIcons.RxMonogram(size = 76.dp)
        }

        Spacer(Modifier.height(12.dp))

        Text(
            text = "A smarter shuffle for Spotify.\nLower the chance of overplayed songs and keep your rotation fresh.",
            style = MaterialTheme.typography.bodyMedium,
            textAlign = TextAlign.Center,
            color = RxTextSecondary
        )

        Spacer(Modifier.height(10.dp))

        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            PaperStamp(
                text = "READ-ONLY SOURCES",
                color = RxTextSecondary,
                bgColor = RxSurfaceElevated.copy(alpha = 0.7f),
                rotationDeg = -2f
            )
            PaperStamp(
                text = "BYOC · PKCE",
                color = RxRedBright,
                bgColor = RxRedWash.copy(alpha = 0.65f),
                rotationDeg = 2f
            )
        }

        Spacer(Modifier.height(16.dp))

        // Compact Update Available banner
        val remoteApp = updateState.manifest?.app
        if (updateState.updateAvailable && !updateState.isDowngrade && remoteApp != null) {
            Surface(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(bottom = 14.dp)
                    .clickable { showUpdatesSheet = true },
                shape = RoundedCornerShape(10.dp),
                color = RxRedWash,
                border = BorderStroke(1.dp, RxRed)
            ) {
                Row(
                    modifier = Modifier.padding(14.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text(
                            text = "Update Available · v${remoteApp.versionName}",
                            style = MaterialTheme.typography.titleSmall.copy(color = RxInk)
                        )
                        Text(
                            text = remoteApp.notes.ifBlank {
                                "Tap to download and install from GitHub"
                            },
                            style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary),
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis
                        )
                    }
                    Spacer(Modifier.width(8.dp))
                    RxBadgeTag("UPDATE", fg = RxOnRed, bg = RxRed)
                }
            }
        }

        // Error card if OAuth failed
        AnimatedVisibility(visible = !errorMessage.isNullOrBlank()) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(bottom = 14.dp)
                    .clip(RoundedCornerShape(10.dp))
                    .background(RxRedWash)
                    .border(1.dp, RxRed, RoundedCornerShape(10.dp))
                    .clickable { onDismissError() }
                    .padding(14.dp)
            ) {
                Column {
                    Text(
                        text = "Couldn't connect Spotify",
                        style = MaterialTheme.typography.titleSmall.copy(color = RxRedBright)
                    )
                    Spacer(Modifier.height(2.dp))
                    Text(
                        text = errorMessage.orEmpty(),
                        style = MaterialTheme.typography.bodySmall.copy(color = RxInk)
                    )
                }
            }
        }

        // Primary BYOC Credentials + Connect Card
        RxCard(accentBorder = true) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Text(
                    text = "℞  SPOTIFY CONNECTION",
                    fontFamily = RxMonoFont,
                    fontSize = 10.sp,
                    fontWeight = FontWeight.Bold,
                    letterSpacing = 1.1.sp,
                    color = RxRedBright
                )
                if (trimmedClientId.isNotEmpty()) {
                    RxBadgeTag(
                        text = if (looksValidClientId) "32-CHAR ID" else "CHECK LENGTH",
                        fg = if (looksValidClientId) WeightHealthy else WeightModerate,
                        bg = if (looksValidClientId) WeightHealthyWash else WeightModerateWash
                    )
                }
            }

            Spacer(Modifier.height(8.dp))
            Text(
                text = "Paste your personal Spotify Developer Client ID below. No Client Secret is required.",
                style = MaterialTheme.typography.bodySmall
            )

            Spacer(Modifier.height(10.dp))

            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                OutlinedTextField(
                    value = clientId,
                    onValueChange = { clientId = it },
                    placeholder = {
                        Text(
                            "Paste 32-character Client ID…",
                            color = RxTextMuted,
                            fontSize = 13.sp
                        )
                    },
                    singleLine = true,
                    modifier = Modifier.weight(1f),
                    textStyle = MaterialTheme.typography.bodyMedium.copy(
                        fontFamily = RxMonoFont,
                        color = RxInk,
                        fontSize = 13.sp
                    ),
                    colors = OutlinedTextFieldDefaults.colors(
                        focusedBorderColor = RxBorderStrong,
                        unfocusedBorderColor = RxBorder,
                        focusedTextColor = RxInk,
                        unfocusedTextColor = RxInk,
                        cursorColor = RxRed,
                        focusedContainerColor = RxCanvas,
                        unfocusedContainerColor = RxCanvas
                    ),
                    shape = RoundedCornerShape(8.dp)
                )
                RxSecondaryButton(
                    text = "Paste",
                    onClick = {
                        clipboard.getText()?.text?.trim()?.takeIf { it.isNotEmpty() }?.let {
                            clientId = it
                        }
                    },
                    modifier = Modifier.height(52.dp)
                )
            }

            Spacer(Modifier.height(14.dp))

            if (isBusy) {
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .height(50.dp)
                        .clip(RoundedCornerShape(10.dp))
                        .background(RxRed.copy(alpha = 0.85f)),
                    contentAlignment = Alignment.Center
                ) {
                    Row(
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(10.dp)
                    ) {
                        CircularProgressIndicator(
                            modifier = Modifier.size(18.dp),
                            color = RxOnRed,
                            strokeWidth = 2.dp
                        )
                        Text(
                            text = "Opening Spotify…",
                            style = MaterialTheme.typography.labelLarge.copy(
                                fontWeight = FontWeight.Bold,
                                color = RxOnRed
                            )
                        )
                    }
                }
            } else {
                RxPrimaryButton(
                    text = "Connect Spotify Account",
                    onClick = { onConnectClick(trimmedClientId, redirectUri.trim()) },
                    enabled = trimmedClientId.isNotEmpty() && redirectUri.trim().isNotEmpty(),
                    modifier = Modifier.fillMaxWidth().height(50.dp)
                )
            }

            if (trimmedClientId.isEmpty()) {
                Spacer(Modifier.height(8.dp))
                Text(
                    text = "Need a Client ID? Follow the 2-minute setup guide below.",
                    style = MaterialTheme.typography.bodySmall,
                    color = RxTextMuted,
                    textAlign = TextAlign.Center,
                    modifier = Modifier.fillMaxWidth()
                )
            }

            Spacer(Modifier.height(10.dp))

            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .clickable { showAdvancedRedirect = !showAdvancedRedirect }
                    .padding(vertical = 4.dp),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Text(
                    text = "Redirect URI: $redirectUri",
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    color = RxTextMuted
                )
                Text(
                    text = if (showAdvancedRedirect) "DONE" else "ADVANCED",
                    fontFamily = RxMonoFont,
                    fontSize = 10.sp,
                    fontWeight = FontWeight.Bold,
                    color = RxTextSecondary
                )
            }

            AnimatedVisibility(visible = showAdvancedRedirect) {
                Column(modifier = Modifier.padding(top = 8.dp)) {
                    Text(
                        text = "Only change this if you know what you're doing — it must match the Android intent filter.",
                        style = MaterialTheme.typography.bodySmall
                    )
                    Spacer(Modifier.height(6.dp))
                    OutlinedTextField(
                        value = redirectUri,
                        onValueChange = { redirectUri = it; copiedRedirect = false },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        textStyle = MaterialTheme.typography.bodyMedium.copy(
                            fontFamily = RxMonoFont,
                            color = RxInk,
                            fontSize = 12.sp
                        ),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxBorderStrong,
                            unfocusedBorderColor = RxBorder,
                            focusedTextColor = RxInk,
                            unfocusedTextColor = RxInk,
                            cursorColor = RxRed,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas
                        ),
                        shape = RoundedCornerShape(8.dp)
                    )
                }
            }
        }

        Spacer(Modifier.height(16.dp))

        // In-Depth Step-by-Step BYOC Setup Guide Card
        RxCard {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .clickable { showGuide = !showGuide },
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = "How to Create Your Spotify Client ID",
                        style = MaterialTheme.typography.titleMedium
                    )
                    Text(
                        text = "Step-by-step BYOC guide · takes ~2 minutes",
                        style = MaterialTheme.typography.bodySmall
                    )
                }
                Text(
                    text = if (showGuide) "HIDE" else "SHOW",
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    fontWeight = FontWeight.Bold,
                    color = RxRedBright
                )
            }

            AnimatedVisibility(visible = showGuide) {
                Column(modifier = Modifier.padding(top = 14.dp)) {
                    Box(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(8.dp))
                            .background(RxCanvas)
                            .border(1.dp, RxBorder, RoundedCornerShape(8.dp))
                            .padding(12.dp)
                    ) {
                        Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            Text(
                                text = "WHY DO I NEED MY OWN CLIENT ID?",
                                fontFamily = RxMonoFont,
                                fontSize = 10.sp,
                                fontWeight = FontWeight.Bold,
                                color = RxRedBright
                            )
                            Text(
                                text = "Spotify limits personal/open-source apps to 5 users per Client ID. " +
                                    "Creating your own free Spotify Developer app removes any user cap and keeps your data strictly between your phone and Spotify.",
                                style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary)
                            )
                        }
                    }

                    Spacer(Modifier.height(14.dp))

                    SetupStepRow(
                        stepNum = "01",
                        title = "Check Requirements",
                        body = "You need an active Spotify Premium account (Spotify requires Premium to create a Developer app on the Personal tier). Your Client ID is stored only on your device."
                    )

                    RxDivider()

                    SetupStepRow(
                        stepNum = "02",
                        title = "Open the Spotify Developer Dashboard",
                        body = "Tap below to open the Dashboard in your browser, sign in with your Spotify account, then click \"Create app\"."
                    ) {
                        Spacer(Modifier.height(8.dp))
                        RxSecondaryButton(
                            text = "Open developer.spotify.com/dashboard",
                            onClick = {
                                runCatching {
                                    context.startActivity(
                                        Intent(
                                            Intent.ACTION_VIEW,
                                            Uri.parse("https://developer.spotify.com/dashboard")
                                        )
                                    )
                                }
                            },
                            modifier = Modifier.fillMaxWidth()
                        )
                    }

                    RxDivider()

                    SetupStepRow(
                        stepNum = "03",
                        title = "Fill in Basic App Details",
                        body = "Enter any name and description you like:\n" +
                            "• App name: PlaylistRX\n" +
                            "• App description: Personal Spotify playlist shuffler\n" +
                            "• Website: leave blank (optional)"
                    )

                    RxDivider()

                    SetupStepRow(
                        stepNum = "04",
                        title = "Add the Exact Redirect URI",
                        body = "Copy this URI character-for-character (no trailing slash or spaces), paste it into the Redirect URIs field, and click the \"Add\" button:"
                    ) {
                        Spacer(Modifier.height(8.dp))
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .clip(RoundedCornerShape(8.dp))
                                .background(RxCanvas)
                                .border(1.dp, RxBorder, RoundedCornerShape(8.dp))
                                .padding(horizontal = 12.dp, vertical = 10.dp),
                            verticalAlignment = Alignment.CenterVertically,
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            Text(
                                text = redirectUri,
                                fontFamily = RxMonoFont,
                                fontSize = 12.sp,
                                fontWeight = FontWeight.SemiBold,
                                color = RxInk,
                                modifier = Modifier.weight(1f)
                            )
                            Spacer(Modifier.width(8.dp))
                            RxSecondaryButton(
                                text = if (copiedRedirect) "Copied!" else "Copy URI",
                                onClick = {
                                    clipboard.setText(AnnotatedString(redirectUri))
                                    copiedRedirect = true
                                },
                                modifier = Modifier.height(34.dp)
                            )
                        }
                    }

                    RxDivider()

                    SetupStepRow(
                        stepNum = "05",
                        title = "Select Web API & Save",
                        body = "Under \"Which API/SDKs are you planning to use?\", check \"Web API\" (you do not need Android SDK). Accept the Developer Terms and click \"Save\"."
                    )

                    RxDivider()

                    SetupStepRow(
                        stepNum = "06",
                        title = "Copy Your Client ID & Connect",
                        body = "On your new app page, click \"Settings\" (top-right) and copy the 32-character Client ID. Ignore \"Client Secret\" — PlaylistRX uses OAuth PKCE so no secret is needed. Paste your Client ID at the top of this screen and tap Connect."
                    )

                    RxDivider()

                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clickable { showTroubleshooting = !showTroubleshooting }
                            .padding(vertical = 4.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Text(
                            text = "Troubleshooting & FAQ",
                            style = MaterialTheme.typography.titleSmall
                        )
                        Text(
                            text = if (showTroubleshooting) "HIDE" else "EXPAND",
                            fontFamily = RxMonoFont,
                            fontSize = 10.sp,
                            fontWeight = FontWeight.Bold,
                            color = RxRedBright
                        )
                    }

                    AnimatedVisibility(visible = showTroubleshooting) {
                        Column(
                            modifier = Modifier.padding(top = 8.dp),
                            verticalArrangement = Arrangement.spacedBy(10.dp)
                        ) {
                            FaqItem(
                                q = "INVALID_CLIENT: Invalid redirect URI",
                                a = "Double-check that \"$redirectUri\" has no spaces or trailing slash, and that you clicked both \"Add\" and \"Save\" in Spotify Dashboard Settings."
                            )
                            FaqItem(
                                q = "403 Forbidden after logging in",
                                a = "Sign in with the same Spotify account that owns the Developer app, confirm \"Web API\" is checked in Settings, or add the account email under User Management (up to 5 users)."
                            )
                            FaqItem(
                                q = "Where do I put my Client Secret?",
                                a = "Nowhere! PlaylistRX uses Spotify's OAuth 2.0 PKCE flow designed for mobile apps — it never asks for or stores a Client Secret."
                            )
                            FaqItem(
                                q = "Can PlaylistRX edit my other playlists?",
                                a = "Never. A built-in write guard strictly blocks modifications to every playlist except [RX] Master and [RX] Radio (and [RX] Songs I Hear Too Much is read-only for tracks)."
                            )
                        }
                    }
                }
            }
        }

        Spacer(Modifier.height(16.dp))

        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            RxIcons.MusicNote(color = RxRedBright, size = 13.dp)
            Text(
                text = "Only edits your 3 [RX] playlists — never touches anything else.",
                style = MaterialTheme.typography.bodySmall,
                color = RxTextMuted
            )
        }
        PaperSignatureFooter(
            label = "BYOC · OAUTH 2.0 PKCE",
            formCode = "FORM PRX-AUTH"
        )
    }
    }

    if (showUpdatesSheet) {
        ModalBottomSheet(
            onDismissRequest = { showUpdatesSheet = false },
            containerColor = RxSurface,
            contentColor = RxInk
        ) {
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .verticalScroll(rememberScrollState())
                    .padding(horizontal = 20.dp, vertical = 6.dp)
                    .padding(bottom = 28.dp),
                verticalArrangement = Arrangement.spacedBy(12.dp)
            ) {
                UpdatesPanel(
                    state = updateState,
                    onSelectBranch = onSelectUpdateBranch,
                    onCheckNow = onCheckUpdates,
                    onToggleAutoCheck = onToggleAutoCheck,
                    onInstallUpdate = onInstallUpdate,
                    onOpenUnknownSourcesSettings = onOpenUnknownSourcesSettings
                )
                RxDivider()
                RxSectionHeader(
                    title = "Pre-Auth Tools",
                    subtitle = "Restore settings or load a Client ID from JSON"
                )
                RxSecondaryButton(
                    text = "Import JSON / config.json",
                    onClick = {
                        importDraft = ""
                        showImportDialog = true
                    },
                    modifier = Modifier.fillMaxWidth()
                )
            }
        }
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
                    placeholder = {
                        Text(
                            "Paste PlaylistRX JSON or Python config.json…",
                            color = RxTextMuted,
                            fontSize = 12.sp
                        )
                    },
                    modifier = Modifier.fillMaxWidth().height(200.dp),
                    textStyle = MaterialTheme.typography.bodySmall.copy(
                        fontFamily = RxMonoFont,
                        color = RxInk
                    )
                )
            },
            confirmButton = {
                TextButton(onClick = {
                    if (onImportJson(importDraft)) {
                        showImportDialog = false
                        showUpdatesSheet = false
                    }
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
}

@Composable
private fun SetupStepRow(
    stepNum: String,
    title: String,
    body: String,
    extra: (@Composable () -> Unit)? = null
) {
    Row(
        modifier = Modifier.fillMaxWidth().padding(vertical = 4.dp),
        verticalAlignment = Alignment.Top
    ) {
        Box(
            modifier = Modifier
                .size(28.dp)
                .clip(RoundedCornerShape(6.dp))
                .background(RxRedWash)
                .border(1.dp, RxRed.copy(alpha = 0.55f), RoundedCornerShape(6.dp)),
            contentAlignment = Alignment.Center
        ) {
            Text(
                text = stepNum,
                fontFamily = RxMonoFont,
                fontSize = 11.sp,
                fontWeight = FontWeight.Bold,
                color = RxRedBright
            )
        }
        Spacer(Modifier.width(12.dp))
        Column(modifier = Modifier.weight(1f)) {
            Text(text = title, style = MaterialTheme.typography.titleSmall)
            Spacer(Modifier.height(3.dp))
            Text(
                text = body,
                style = MaterialTheme.typography.bodySmall.copy(
                    color = RxTextSecondary,
                    lineHeight = 18.sp
                )
            )
            extra?.invoke()
        }
    }
}

@Composable
private fun FaqItem(q: String, a: String) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .clip(RoundedCornerShape(8.dp))
            .background(RxCanvas)
            .border(1.dp, RxBorder, RoundedCornerShape(8.dp))
            .padding(10.dp)
    ) {
        Text(text = q, style = MaterialTheme.typography.titleSmall.copy(fontSize = 13.sp))
        Spacer(Modifier.height(3.dp))
        Text(text = a, style = MaterialTheme.typography.bodySmall.copy(color = RxTextSecondary))
    }
}
