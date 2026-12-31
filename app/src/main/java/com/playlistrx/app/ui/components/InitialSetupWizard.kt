package com.playlistrx.app.ui.components

import android.app.TimePickerDialog
import android.os.Build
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
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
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
import androidx.compose.ui.text.SpanStyle
import androidx.compose.ui.text.buildAnnotatedString
import androidx.compose.ui.text.font.FontStyle
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.withStyle
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.window.Dialog
import androidx.compose.ui.window.DialogProperties
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.PlaylistSummaryOption
import com.playlistrx.app.ui.playlist.SourcePlaylistPickerDialog
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxIcons
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightModerateWash
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.ui.theme.WeightZeroWash
import com.playlistrx.app.worker.RefillScheduler
import java.time.LocalTime
import java.time.format.DateTimeFormatter
import kotlin.math.roundToInt

/**
 * 5-screen Initial Setup Wizard styled like a printed PlaylistRX prescription pad sheet.
 * Shown automatically once after first Spotify login, and relaunchable anytime from Settings.
 */
@OptIn(ExperimentalLayoutApi::class)
@Composable
fun InitialSetupWizardDialog(
    settings: AppSettings,
    availablePlaylists: List<PlaylistSummaryOption>,
    loadingPlaylists: Boolean,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onLoadPlaylists: () -> Unit,
    onComplete: () -> Unit
) {
    var step by remember { mutableIntStateOf(0) } // 0..4
    var showSourcePicker by remember { mutableStateOf(false) }
    val scrollState = rememberScrollState()
    val context = LocalContext.current
    val lifecycleOwner = LocalLifecycleOwner.current

    var batteryUnrestricted by remember { mutableStateOf(RefillScheduler.isIgnoringBatteryOptimizations(context)) }
    var exactAlarmAllowed by remember { mutableStateOf(RefillScheduler.canScheduleExactAlarms(context)) }

    LaunchedEffect(step) {
        scrollState.scrollTo(0)
    }

    DisposableEffect(lifecycleOwner) {
        val observer = LifecycleEventObserver { _, event ->
            if (event == Lifecycle.Event.ON_RESUME) {
                batteryUnrestricted = RefillScheduler.isIgnoringBatteryOptimizations(context)
                exactAlarmAllowed = RefillScheduler.canScheduleExactAlarms(context)
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose { lifecycleOwner.lifecycle.removeObserver(observer) }
    }

    val sch = settings.schedule
    val formattedTime = LocalTime.of(sch.hourOfDay.coerceIn(0, 23), sch.minuteOfHour.coerceIn(0, 59))
        .format(DateTimeFormatter.ofPattern("h:mm a"))

    Dialog(
        onDismissRequest = { /* Keep open until user picks Skip or Done */ },
        properties = DialogProperties(
            dismissOnBackPress = false,
            dismissOnClickOutside = false,
            usePlatformDefaultWidth = false
        )
    ) {
        Surface(
            modifier = Modifier
                .fillMaxWidth(0.94f)
                .padding(vertical = 20.dp)
                .heightIn(max = 640.dp),
            shape = RoundedCornerShape(6.dp),
            color = RxCanvas,
            border = BorderStroke(1.5.dp, RxBorder)
        ) {
            Column(modifier = Modifier.fillMaxWidth()) {
                // Classic printed prescription-pad double top rule
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .height(3.dp)
                        .background(RxInk)
                )
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .height(2.dp)
                        .background(RxCanvas)
                )
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .height(1.5.dp)
                        .background(RxRed)
                )

                // Top header: step badge, dots, Skip
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 16.dp, vertical = 10.dp),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text(
                        text = "SETUP · STEP ${step + 1} / 5",
                        fontFamily = RxMonoFont,
                        fontSize = 10.sp,
                        fontWeight = FontWeight.Bold,
                        letterSpacing = 1.sp,
                        color = RxRedBright
                    )
                    Row(
                        horizontalArrangement = Arrangement.spacedBy(5.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        for (i in 0..4) {
                            Box(
                                modifier = Modifier
                                    .size(if (i == step) 8.dp else 6.dp)
                                    .clip(CircleShape)
                                    .background(if (i <= step) RxRed else RxBorder.copy(alpha = 0.25f))
                            )
                        }
                    }
                    Text(
                        text = "Skip",
                        fontFamily = RxMonoFont,
                        fontSize = 11.sp,
                        fontWeight = FontWeight.Medium,
                        color = RxTextSecondary,
                        modifier = Modifier
                            .clip(RoundedCornerShape(4.dp))
                            .clickable { onComplete() }
                            .padding(horizontal = 8.dp, vertical = 4.dp)
                    )
                }

                PaperTearDivider(compact = true, modifier = Modifier.padding(horizontal = 16.dp))

                // Scrollable step body
                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .weight(1f, fill = false)
                        .verticalScroll(scrollState)
                        .padding(horizontal = 18.dp, vertical = 14.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp)
                ) {
                    when (step) {
                        0 -> {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(12.dp)
                            ) {
                                Box(
                                    modifier = Modifier
                                        .size(44.dp)
                                        .clip(RoundedCornerShape(8.dp))
                                        .background(RxSurface)
                                        .border(1.dp, RxBorder, RoundedCornerShape(8.dp)),
                                    contentAlignment = Alignment.Center
                                ) {
                                    RxIcons.RxMonogram(size = 30.dp)
                                }
                                Column(
                                    modifier = Modifier.weight(1f),
                                    verticalArrangement = Arrangement.spacedBy(2.dp)
                                ) {
                                    Text(
                                        text = "Welcome to PlaylistRX",
                                        style = MaterialTheme.typography.titleLarge.copy(
                                            fontSize = 18.sp,
                                            lineHeight = 22.sp
                                        )
                                    )
                                    Text(
                                        text = "The FIX your playlist needs!",
                                        style = MaterialTheme.typography.titleSmall.copy(
                                            fontSize = 13.sp,
                                            color = RxRedBright,
                                            fontWeight = FontWeight.Bold
                                        )
                                    )
                                }
                            }

                            Text(
                                text = buildAnnotatedString {
                                    append("PlaylistRX shuffles your playlists intelligently based on ")
                                    withStyle(SpanStyle(fontStyle = FontStyle.Italic, fontWeight = FontWeight.Bold, color = RxRedBright)) {
                                        append("weight")
                                    }
                                    append(". It assigns each of your songs a weight from 10 to 1. When shuffling your playlist, it rolls based on the weight to determine if that song is shuffled into your playlist today (A weight of 6 has a 6/10 chance of being included). It decides this again each time it runs.")
                                },
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxInk,
                                    lineHeight = 20.sp
                                )
                            )

                            Text(
                                text = "You can customize what impacts the weight, such as your top listened to songs, songs from artists you don't like, or songs you hear too much.",
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxTextSecondary,
                                    lineHeight = 20.sp
                                )
                            )

                            PaperTearDivider()

                            Text(
                                text = "By default PlaylistRX runs daily at 3am",
                                style = MaterialTheme.typography.titleSmall
                            )

                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clip(RoundedCornerShape(4.dp))
                                    .background(RxSurface)
                                    .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                                    .clickable {
                                        TimePickerDialog(
                                            context,
                                            android.R.style.Theme_Material_Light_Dialog_Alert,
                                            { _, h, m ->
                                                onUpdateSettings {
                                                    it.copy(schedule = it.schedule.copy(hourOfDay = h, minuteOfHour = m))
                                                }
                                            },
                                            sch.hourOfDay,
                                            sch.minuteOfHour,
                                            false
                                        ).show()
                                    }
                                    .padding(horizontal = 12.dp, vertical = 10.dp),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.SpaceBetween
                            ) {
                                Column {
                                    Text("Daily Run Time", style = MaterialTheme.typography.titleSmall)
                                    Text("Tap to change", style = MaterialTheme.typography.bodySmall)
                                }
                                Text(
                                    text = formattedTime,
                                    fontFamily = RxMonoFont,
                                    fontSize = 14.sp,
                                    fontWeight = FontWeight.Bold,
                                    color = RxRedBright
                                )
                            }

                            FlowRow(
                                horizontalArrangement = Arrangement.spacedBy(6.dp),
                                verticalArrangement = Arrangement.spacedBy(6.dp)
                            ) {
                                RxBadgeTag(
                                    text = if (batteryUnrestricted) "BATTERY: UNRESTRICTED" else "BATTERY: RESTRICTED",
                                    fg = if (batteryUnrestricted) WeightHealthy else WeightZero,
                                    bg = if (batteryUnrestricted) WeightHealthyWash else WeightZeroWash
                                )
                                RxBadgeTag(
                                    text = if (exactAlarmAllowed) "ALARM: EXACT" else "ALARM: APPROX",
                                    fg = if (exactAlarmAllowed) WeightHealthy else WeightModerate,
                                    bg = if (exactAlarmAllowed) WeightHealthyWash else WeightModerateWash
                                )
                            }

                            if (!batteryUnrestricted) {
                                RxSecondaryButton(
                                    text = "Allow Unrestricted Background",
                                    onClick = { RefillScheduler.openBatteryOptimizationSettings(context) },
                                    modifier = Modifier.fillMaxWidth()
                                )
                            }
                            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S && !exactAlarmAllowed) {
                                RxSecondaryButton(
                                    text = "Allow Exact Alarms",
                                    onClick = { RefillScheduler.openExactAlarmSettings(context) },
                                    modifier = Modifier.fillMaxWidth()
                                )
                            }
                            if (RefillScheduler.isXiaomiOrHyperOs()) {
                                RxSecondaryButton(
                                    text = "Open HyperOS Autostart Settings",
                                    onClick = { RefillScheduler.openOemAutostartSettings(context) },
                                    modifier = Modifier.fillMaxWidth()
                                )
                            }
                        }

                        1 -> {
                            WizardPlaylistHeader(
                                role = ManagedPlaylistRole.MASTER,
                                title = settings.global.playlistNameFor(ManagedPlaylistRole.MASTER)
                            )
                            Text(
                                text = "This is your primary playlist. PlaylistRX will take all the songs from the playlist sources you choose below, then shuffle and add songs based on weight. It will change every time PlaylistRX runs.",
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxInk,
                                    lineHeight = 20.sp
                                )
                            )

                            Text(
                                text = "PlaylistRX never edits any of your other playlists. Only playlists with the [RX] prefix are changed.",
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxTextSecondary,
                                    lineHeight = 20.sp
                                )
                            )

                            PaperTearDivider()

                            Text("Source Playlists", style = MaterialTheme.typography.titleSmall)
                            if (settings.global.playlistsToInclude.isEmpty()) {
                                Text(
                                    text = "No source playlists selected yet",
                                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                                )
                            } else {
                                FlowRow(
                                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                                    verticalArrangement = Arrangement.spacedBy(6.dp)
                                ) {
                                    settings.global.playlistsToInclude.forEach { name ->
                                        RxBadgeTag(name, fg = RxInk, bg = RxSurfaceElevated)
                                    }
                                }
                            }
                            RxSecondaryButton(
                                text = "Pick Source Playlists",
                                onClick = {
                                    onLoadPlaylists()
                                    showSourcePicker = true
                                },
                                modifier = Modifier.fillMaxWidth()
                            )

                            Spacer(Modifier.height(4.dp))

                            RxSliderRow(
                                title = "Master Songs Cap (before Radio)",
                                valueText = "${settings.master.masterSongsLimit}",
                                value = settings.master.masterSongsLimit.toFloat(),
                                valueRange = 50f..2000f,
                                subtitle = "Max songs kept from your source playlists before Radio songs are mixed in.",
                                onValueChange = { v ->
                                    val snapped = (v / 25f).roundToInt() * 25
                                    onUpdateSettings { it.copy(master = it.master.copy(masterSongsLimit = snapped)) }
                                }
                            )
                        }

                        2 -> {
                            WizardPlaylistHeader(
                                role = ManagedPlaylistRole.RADIO,
                                title = settings.global.playlistNameFor(ManagedPlaylistRole.RADIO)
                            )
                            Text(
                                text = "This is the radio. PlaylistRX picks dozens of artists randomly from the songs in your source playlists, then adds some of the other top songs from that artist into Radio. You'll hear songs you know and songs from familiar artists without hearing completely random stuff.",
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxInk,
                                    lineHeight = 20.sp
                                )
                            )

                            PaperTearDivider()

                            val estPool = settings.radio.numberOfRadioArtists * settings.radio.radioArtistSongs
                            Box(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clip(RoundedCornerShape(4.dp))
                                    .background(RxSurface)
                                    .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                                    .padding(horizontal = 12.dp, vertical = 8.dp)
                            ) {
                                Text(
                                    text = "Estimated pool: ~$estPool songs before weight filtering",
                                    fontFamily = RxMonoFont,
                                    fontSize = 11.sp,
                                    color = RxRedBright,
                                    fontWeight = FontWeight.Bold
                                )
                            }
                            RxSliderRow(
                                title = "Seed Artists",
                                valueText = "${settings.radio.numberOfRadioArtists}",
                                value = settings.radio.numberOfRadioArtists.toFloat(),
                                valueRange = 5f..200f,
                                subtitle = "How many random artists to pull from your source pool each run.",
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
                                subtitle = "How many top songs to pick from each artist before filtering.",
                                onValueChange = { v ->
                                    onUpdateSettings { it.copy(radio = it.radio.copy(radioArtistSongs = v.roundToInt())) }
                                }
                            )
                        }

                        3 -> {
                            WizardPlaylistHeader(
                                role = ManagedPlaylistRole.TOO_MUCH,
                                title = settings.global.playlistNameFor(ManagedPlaylistRole.TOO_MUCH),
                                stamp = "READ-ONLY"
                            )
                            val blThreshold = settings.global.weighting.artistBlacklistMinSongs
                            Text(
                                text = "This playlist is for you to fill up. Any time you hear a song play that you're sick of hearing, just add it to this playlist in Spotify. PlaylistRX will know to lower the weight of that song so you'll hear it less. Add the same song multiple times and you'll hear it even less. Add multiple songs by the same artist and you'll hear less of that artist, or add $blThreshold songs by one artist to blacklist them entirely.",
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxInk,
                                    lineHeight = 20.sp
                                )
                            )

                            Box(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clip(RoundedCornerShape(4.dp))
                                    .background(RxSurface)
                                    .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                                    .padding(12.dp)
                            ) {
                                Text(
                                    text = "You can adjust all song penalties and the auto-blacklist threshold anytime inside Playlists → Songs I Hear Too Much → Settings, or in Settings → Global Settings.",
                                    style = MaterialTheme.typography.bodySmall.copy(
                                        color = RxTextSecondary,
                                        lineHeight = 18.sp
                                    )
                                )
                            }
                        }

                        else -> {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                verticalAlignment = Alignment.CenterVertically,
                                horizontalArrangement = Arrangement.spacedBy(12.dp)
                            ) {
                                Box(
                                    modifier = Modifier
                                        .size(44.dp)
                                        .clip(RoundedCornerShape(8.dp))
                                        .background(RxSurface)
                                        .border(1.dp, RxBorder, RoundedCornerShape(8.dp)),
                                    contentAlignment = Alignment.Center
                                ) {
                                    RxIcons.MixerSliders(color = RxRed, size = 24.dp)
                                }
                                Column(
                                    modifier = Modifier.weight(1f),
                                    verticalArrangement = Arrangement.spacedBy(2.dp)
                                ) {
                                    Text(
                                        text = "Customize & Stay Updated",
                                        style = MaterialTheme.typography.titleLarge.copy(
                                            fontSize = 18.sp,
                                            lineHeight = 22.sp
                                        )
                                    )
                                    Text(
                                        text = "FINE-TUNE & AUTO-UPDATER",
                                        fontFamily = RxMonoFont,
                                        fontSize = 10.sp,
                                        fontWeight = FontWeight.Bold,
                                        letterSpacing = 0.8.sp,
                                        color = RxRedBright
                                    )
                                }
                            }

                            Text(
                                text = "You can deeply customize the settings and weighting of each playlist individually, and search your playlists to see the weight of each song and why they were added or rejected.",
                                style = MaterialTheme.typography.bodyMedium.copy(
                                    fontSize = 13.5.sp,
                                    color = RxInk,
                                    lineHeight = 20.sp
                                )
                            )

                            Box(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .clip(RoundedCornerShape(4.dp))
                                    .background(RxSurface)
                                    .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
                                    .padding(12.dp)
                            ) {
                                Text(
                                    text = "This app does not auto-update from the Play store, but includes an auto-updater to pull from our github. Head to Settings > App & Account to update the app as needed.",
                                    style = MaterialTheme.typography.bodyMedium.copy(
                                        fontSize = 13.5.sp,
                                        color = RxInk,
                                        lineHeight = 20.sp
                                    )
                                )
                            }
                        }
                    }
                }

                PaperTearDivider(compact = true, modifier = Modifier.padding(horizontal = 16.dp))

                // Bottom navigation controls
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 16.dp, vertical = 12.dp),
                    horizontalArrangement = Arrangement.spacedBy(10.dp),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    if (step > 0) {
                        RxSecondaryButton(
                            text = "Back",
                            onClick = { step-- },
                            modifier = Modifier.weight(1f)
                        )
                    }
                    RxPrimaryButton(
                        text = if (step < 4) "Next" else "Done",
                        onClick = {
                            if (step < 4) step++ else onComplete()
                        },
                        modifier = Modifier.weight(1f)
                    )
                }
            }
        }
    }

    if (showSourcePicker) {
        SourcePlaylistPickerDialog(
            available = availablePlaylists,
            selected = settings.global.playlistsToInclude,
            loading = loadingPlaylists,
            onDismiss = { showSourcePicker = false },
            onSave = { picked ->
                onUpdateSettings { it.copy(global = it.global.copy(playlistsToInclude = picked)) }
                showSourcePicker = false
            }
        )
    }
}

@Composable
private fun WizardPlaylistHeader(
    role: ManagedPlaylistRole,
    title: String,
    stamp: String? = null
) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically
    ) {
        Image(
            painter = painterResource(role.coverDrawableRes()),
            contentDescription = title,
            contentScale = ContentScale.Crop,
            modifier = Modifier
                .size(56.dp)
                .clip(RoundedCornerShape(4.dp))
                .border(1.dp, RxBorder, RoundedCornerShape(4.dp))
        )
        Spacer(Modifier.width(12.dp))
        Column(modifier = Modifier.weight(1f)) {
            Text(
                text = title,
                style = MaterialTheme.typography.titleLarge.copy(
                    fontSize = 18.sp,
                    lineHeight = 22.sp
                )
            )
            if (stamp != null) {
                Spacer(Modifier.height(4.dp))
                PaperStamp(
                    text = stamp,
                    color = WeightModerate,
                    bgColor = WeightModerateWash.copy(alpha = 0.72f),
                    rotationDeg = -2f
                )
            }
        }
    }
}
