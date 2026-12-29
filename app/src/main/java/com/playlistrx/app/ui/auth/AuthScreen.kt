package com.playlistrx.app.ui.auth

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.Image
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
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.res.painterResource
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.R
import com.playlistrx.app.ui.components.RxBadgePill
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxSecondaryButton
import com.playlistrx.app.ui.theme.PharmacyIcons
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary

@Composable
fun AuthScreen(
    initialClientId: String,
    initialRedirectUri: String,
    isBusy: Boolean,
    errorMessage: String?,
    onConnectClick: (clientId: String, redirectUri: String) -> Unit,
    onDismissError: () -> Unit
) {
    var clientId by remember(initialClientId) { mutableStateOf(initialClientId) }
    var redirectUri by remember(initialRedirectUri) { mutableStateOf(initialRedirectUri) }
    var showCredentials by remember { mutableStateOf(false) }
    var copiedRedirect by remember { mutableStateOf(false) }
    val clipboard = LocalClipboardManager.current

    Column(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas)
            .verticalScroll(rememberScrollState())
            .padding(horizontal = 24.dp, vertical = 32.dp),
        horizontalAlignment = Alignment.CenterHorizontally,
        verticalArrangement = Arrangement.Center
    ) {
        Spacer(Modifier.height(16.dp))

        // Handmade Pharmacy Bottle Emblem
        Box(
            modifier = Modifier
                .size(164.dp)
                .clip(RoundedCornerShape(38.dp))
                .background(RxSurfaceElevated)
                .border(1.dp, RxBorderStrong, RoundedCornerShape(38.dp)),
            contentAlignment = Alignment.Center
        ) {
            Image(
                painter = painterResource(R.drawable.ic_brand_bottle),
                contentDescription = "PlaylistRX app emblem",
                modifier = Modifier.size(148.dp)
            )
        }

        Spacer(Modifier.height(22.dp))

        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            PharmacyIcons.RxMonogram(color = RxRedBright, size = 26.dp)
            Text(
                text = "PlaylistRX",
                style = MaterialTheme.typography.headlineLarge
            )
        }

        Spacer(Modifier.height(8.dp))

        Text(
            text = "A daily prescription for Spotify's shuffle.\nWeigh down overplayed tracks and keep your rotation fresh.",
            style = MaterialTheme.typography.bodyMedium,
            textAlign = TextAlign.Center,
            color = RxTextSecondary
        )

        Spacer(Modifier.height(16.dp))

        // Cute prescription stamp pills
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            RxBadgePill("READ-ONLY SOURCES", fg = RxTextSecondary, bg = RxSurfaceElevated)
            RxBadgePill("AUTO 3:00 AM", fg = RxRedBright, bg = RxRedWash)
        }

        Spacer(Modifier.height(28.dp))

        // Error card if OAuth failed
        AnimatedVisibility(visible = !errorMessage.isNullOrBlank()) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(bottom = 16.dp)
                    .clip(RoundedCornerShape(14.dp))
                    .background(RxRedWash)
                    .border(1.dp, RxRed.copy(alpha = 0.55f), RoundedCornerShape(14.dp))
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
                        style = MaterialTheme.typography.bodySmall.copy(color = RxCream)
                    )
                }
            }
        }

        if (isBusy) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .height(52.dp)
                    .clip(CircleShape)
                    .background(RxRed.copy(alpha = 0.85f)),
                contentAlignment = Alignment.Center
            ) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.spacedBy(10.dp)
                ) {
                    CircularProgressIndicator(
                        modifier = Modifier.size(18.dp),
                        color = RxCream,
                        strokeWidth = 2.dp
                    )
                    Text(
                        text = "Opening Spotify…",
                        style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.Bold)
                    )
                }
            }
        } else {
            RxPrimaryButton(
                text = "Connect Spotify Account",
                onClick = { onConnectClick(clientId, redirectUri) },
                modifier = Modifier.fillMaxWidth().height(52.dp)
            )
        }

        Spacer(Modifier.height(14.dp))

        // Subtle safety assurance
        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            PharmacyIcons.CrossBadge(color = RxRedBright, size = 12.dp)
            Text(
                text = "Only edits your 3 [RX] playlists — never touches anything else.",
                style = MaterialTheme.typography.bodySmall,
                color = RxTextMuted
            )
        }

        Spacer(Modifier.height(26.dp))

        // Expandable Spotify Developer App Credentials card
        RxCard {
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .clickable { showCredentials = !showCredentials },
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = "Spotify App Credentials",
                        style = MaterialTheme.typography.titleSmall
                    )
                    Text(
                        text = "Pre-filled PKCE setup · tap to inspect or customize",
                        style = MaterialTheme.typography.bodySmall
                    )
                }
                Text(
                    text = if (showCredentials) "HIDE" else "EDIT",
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    fontWeight = FontWeight.Bold,
                    color = RxRedBright
                )
            }

            AnimatedVisibility(visible = showCredentials) {
                Column(modifier = Modifier.padding(top = 14.dp)) {
                    Text(
                        text = "In your Spotify Developer Dashboard, add this exact Redirect URI under your app settings:",
                        style = MaterialTheme.typography.bodySmall
                    )
                    Spacer(Modifier.height(8.dp))
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(10.dp))
                            .background(RxCanvas)
                            .border(1.dp, RxBorder, RoundedCornerShape(10.dp))
                            .padding(horizontal = 12.dp, vertical = 10.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Text(
                            text = redirectUri,
                            fontFamily = RxMonoFont,
                            fontSize = 12.sp,
                            color = RxCream,
                            modifier = Modifier.weight(1f)
                        )
                        Spacer(Modifier.width(8.dp))
                        RxSecondaryButton(
                            text = if (copiedRedirect) "Copied!" else "Copy",
                            onClick = {
                                clipboard.setText(AnnotatedString(redirectUri))
                                copiedRedirect = true
                            },
                            modifier = Modifier.height(34.dp)
                        )
                    }

                    Spacer(Modifier.height(12.dp))
                    Text(
                        text = "Client ID",
                        style = MaterialTheme.typography.labelMedium
                    )
                    Spacer(Modifier.height(4.dp))
                    OutlinedTextField(
                        value = clientId,
                        onValueChange = { clientId = it },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxRedBright,
                            unfocusedBorderColor = RxBorderStrong,
                            focusedTextColor = RxCream,
                            unfocusedTextColor = RxCream,
                            cursorColor = RxRedBright,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas
                        ),
                        shape = RoundedCornerShape(12.dp)
                    )

                    Spacer(Modifier.height(10.dp))
                    Text(
                        text = "Redirect URI",
                        style = MaterialTheme.typography.labelMedium
                    )
                    Spacer(Modifier.height(4.dp))
                    OutlinedTextField(
                        value = redirectUri,
                        onValueChange = { redirectUri = it; copiedRedirect = false },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                        colors = OutlinedTextFieldDefaults.colors(
                            focusedBorderColor = RxRedBright,
                            unfocusedBorderColor = RxBorderStrong,
                            focusedTextColor = RxCream,
                            unfocusedTextColor = RxCream,
                            cursorColor = RxRedBright,
                            focusedContainerColor = RxCanvas,
                            unfocusedContainerColor = RxCanvas
                        ),
                        shape = RoundedCornerShape(12.dp)
                    )
                }
            }
        }
    }
}
