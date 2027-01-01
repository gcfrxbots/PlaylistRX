package com.playlistrx.app.ui.components

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxScope
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedTextFieldDefaults
import androidx.compose.material3.Slider
import androidx.compose.material3.SliderDefaults
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.SwitchDefaults
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberUpdatedState
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.focus.onFocusChanged
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.PathEffect
import androidx.compose.ui.text.TextRange
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.TextFieldValue
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.R
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.RunRecord
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightEvaluation
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxBorderSubtle
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxIcons
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxOnRed
import com.playlistrx.app.ui.theme.RxPaperMargin
import com.playlistrx.app.ui.theme.RxPaperRule
import com.playlistrx.app.ui.theme.RxPaperShadow
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightFatigue
import com.playlistrx.app.ui.theme.WeightFatigueWash
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightModerate
import com.playlistrx.app.ui.theme.WeightModerateWash
import com.playlistrx.app.ui.theme.WeightZero
import com.playlistrx.app.ui.theme.WeightZeroWash
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import kotlinx.coroutines.delay

fun ManagedPlaylistRole.coverDrawableRes(): Int = when (this) {
    ManagedPlaylistRole.MASTER -> R.drawable.cover_master
    ManagedPlaylistRole.RADIO -> R.drawable.cover_radio
    ManagedPlaylistRole.TOO_MUCH -> R.drawable.cover_too_much
}

enum class CustomCoverPreset(
    val coverId: String,
    val label: String,
    val assetPath: String,
    val drawableRes: Int
) {
    CUSTOM_01("custom_01", "Mix Tape", "covers/custom_01.jpg", R.drawable.cover_custom_01),
    CUSTOM_02("custom_02", "Headphones", "covers/custom_02.jpg", R.drawable.cover_custom_02),
    CUSTOM_03("custom_03", "Soundwave", "covers/custom_03.jpg", R.drawable.cover_custom_03),
    CUSTOM_04("custom_04", "Strings", "covers/custom_04.jpg", R.drawable.cover_custom_04),
    CUSTOM_05("custom_05", "Speaker", "covers/custom_05.jpg", R.drawable.cover_custom_05),
    CUSTOM_06("custom_06", "Melody", "covers/custom_06.jpg", R.drawable.cover_custom_06),
    CUSTOM_07("custom_07", "Vocals", "covers/custom_07.jpg", R.drawable.cover_custom_07),
    CUSTOM_08("custom_08", "Crate Dig", "covers/custom_08.jpg", R.drawable.cover_custom_08),
    CUSTOM_09("custom_09", "Keys", "covers/custom_09.jpg", R.drawable.cover_custom_09),
    CUSTOM_10("custom_10", "Rhythm", "covers/custom_10.jpg", R.drawable.cover_custom_10),
    CUSTOM_11("custom_11", "Compact", "covers/custom_11.jpg", R.drawable.cover_custom_11),
    CUSTOM_12("custom_12", "Energy", "covers/custom_12.jpg", R.drawable.cover_custom_12),
    PRESET_CHILL("preset_chill", "Chill", "covers/preset_chill.jpg", R.drawable.cover_preset_chill),
    PRESET_WORKOUT("preset_workout", "Workout", "covers/preset_workout.jpg", R.drawable.cover_preset_workout),
    PRESET_OLD_SCHOOL("preset_old_school", "Old School", "covers/preset_old_school.jpg", R.drawable.cover_preset_old_school),
    PRESET_FOCUS("preset_focus", "Focus", "covers/preset_focus.jpg", R.drawable.cover_preset_focus),
    PRESET_ROAD_TRIP("preset_road_trip", "Road Trip", "covers/preset_road_trip.jpg", R.drawable.cover_preset_road_trip),
    PRESET_LATE_NIGHT("preset_late_night", "Late Night", "covers/preset_late_night.jpg", R.drawable.cover_preset_late_night),
    PRESET_DISCOVERY("preset_discovery", "Discovery", "covers/preset_discovery.jpg", R.drawable.cover_preset_discovery),
    PRESET_MODERN("preset_modern", "Modern Mix", "covers/preset_modern.jpg", R.drawable.cover_preset_modern);

    companion object {
        fun forId(coverId: String): CustomCoverPreset =
            entries.firstOrNull { it.coverId == coverId } ?: CUSTOM_01
    }
}

fun customCoverDrawableRes(coverId: String): Int = CustomCoverPreset.forId(coverId).drawableRes

fun weightColors(weight: Float, isBlacklisted: Boolean): Pair<Color, Color> = when {
    isBlacklisted || weight <= 0f -> WeightZero to WeightZeroWash
    weight < 4f -> WeightFatigue to WeightFatigueWash
    weight < 8f -> WeightModerate to WeightModerateWash
    else -> WeightHealthy to WeightHealthyWash
}

/**
 * Ruled prescription-paper background: warm parchment with subtle horizontal writing lines
 * and a faint vintage red vertical margin rule along the left side.
 */
@Composable
fun RxPaperCanvas(
    modifier: Modifier = Modifier,
    content: @Composable BoxScope.() -> Unit
) {
    Box(
        modifier = modifier
            .fillMaxSize()
            .background(RxCanvas)
            .drawBehind {
                val ruleStep = 32.dp.toPx()
                val ruleStroke = 1.dp.toPx()
                var y = ruleStep
                while (y < size.height) {
                    drawLine(
                        color = RxPaperRule,
                        start = Offset(0f, y),
                        end = Offset(size.width, y),
                        strokeWidth = ruleStroke
                    )
                    y += ruleStep
                }
                val marginX = 18.dp.toPx()
                drawLine(
                    color = RxPaperMargin.copy(alpha = 0.78f),
                    start = Offset(marginX, 0f),
                    end = Offset(marginX, size.height),
                    strokeWidth = 1.dp.toPx()
                )
            },
        content = content
    )
}

@Composable
fun RxCard(
    modifier: Modifier = Modifier,
    accentBorder: Boolean = false,
    content: @Composable ColumnScope.() -> Unit
) {
    PaperFormBox(
        modifier = modifier,
        accentBorder = accentBorder,
        fillAlpha = if (accentBorder) 0.56f else 0.48f,
        showRegistrationTicks = accentBorder,
        content = content
    )
}

@Composable
fun RxSectionHeader(
    title: String,
    subtitle: String? = null,
    modifier: Modifier = Modifier,
    trailing: (@Composable () -> Unit)? = null
) {
    Row(
        modifier = modifier.fillMaxWidth(),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Column(modifier = Modifier.weight(1f)) {
            Text(
                text = title.uppercase(Locale.US),
                style = MaterialTheme.typography.labelMedium.copy(
                    color = RxRedBright,
                    letterSpacing = 1.1.sp,
                    fontWeight = FontWeight.Bold
                )
            )
            if (!subtitle.isNullOrBlank()) {
                Spacer(Modifier.height(2.dp))
                Text(text = subtitle, style = MaterialTheme.typography.bodySmall)
            }
        }
        trailing?.invoke()
    }
}

@Composable
fun WeightBadge(
    evaluation: WeightEvaluation,
    modifier: Modifier = Modifier
) {
    val (fg, bg) = weightColors(evaluation.finalWeight, evaluation.isBlacklisted)
    val label = if (evaluation.isBlacklisted) "BLK" else WeightCalculator.trimNum(evaluation.finalWeight)
    Row(
        modifier = modifier
            .clip(RoundedCornerShape(3.dp))
            .background(bg.copy(alpha = 0.85f))
            .border(1.1.dp, fg.copy(alpha = 0.72f), RoundedCornerShape(3.dp))
            .padding(horizontal = 7.dp, vertical = 3.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(4.dp)
    ) {
        Box(
            modifier = Modifier
                .size(5.dp)
                .clip(CircleShape)
                .background(fg)
        )
        Text(
            text = label,
            fontFamily = RxMonoFont,
            fontSize = 11.sp,
            fontWeight = FontWeight.Bold,
            color = fg
        )
    }
}

@Composable
fun RxBadgeTag(
    text: String,
    modifier: Modifier = Modifier,
    fg: Color = RxRedBright,
    bg: Color = RxRedWash
) {
    Box(
        modifier = modifier
            .clip(RoundedCornerShape(3.dp))
            .background(bg.copy(alpha = 0.84f))
            .border(1.dp, fg.copy(alpha = 0.55f), RoundedCornerShape(3.dp))
            .padding(horizontal = 6.dp, vertical = 2.5.dp)
    ) {
        Text(
            text = text,
            fontFamily = RxMonoFont,
            fontSize = 10.sp,
            fontWeight = FontWeight.Bold,
            color = fg,
            letterSpacing = 0.45.sp
        )
    }
}

@Composable
fun RxPrimaryButton(
    text: String,
    onClick: () -> Unit,
    modifier: Modifier = Modifier,
    enabled: Boolean = true
) {
    Button(
        onClick = onClick,
        enabled = enabled,
        modifier = modifier.heightIn(min = 48.dp),
        shape = RoundedCornerShape(10.dp),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 10.dp),
        colors = ButtonDefaults.buttonColors(
            containerColor = RxRed,
            contentColor = RxOnRed,
            disabledContainerColor = RxSurfaceElevated,
            disabledContentColor = RxTextMuted
        )
    ) {
        Text(
            text = text,
            textAlign = TextAlign.Center,
            style = MaterialTheme.typography.labelLarge.copy(
                fontWeight = FontWeight.Bold,
                color = if (enabled) RxOnRed else RxTextMuted
            )
        )
    }
}

@Composable
fun RxSecondaryButton(
    text: String,
    onClick: () -> Unit,
    modifier: Modifier = Modifier,
    enabled: Boolean = true
) {
    OutlinedButton(
        onClick = onClick,
        enabled = enabled,
        modifier = modifier.heightIn(min = 44.dp),
        shape = RoundedCornerShape(10.dp),
        contentPadding = PaddingValues(horizontal = 14.dp, vertical = 8.dp),
        border = BorderStroke(1.dp, if (enabled) RxBorder else RxBorderSubtle),
        colors = ButtonDefaults.outlinedButtonColors(
            containerColor = RxCanvas,
            contentColor = RxInk,
            disabledContentColor = RxTextMuted
        )
    ) {
        Text(
            text = text,
            textAlign = TextAlign.Center,
            style = MaterialTheme.typography.labelLarge.copy(
                color = if (enabled) RxInk else RxTextMuted
            )
        )
    }
}

@Composable
fun RxToggleRow(
    title: String,
    subtitle: String? = null,
    checked: Boolean,
    onCheckedChange: (Boolean) -> Unit,
    enabled: Boolean = true
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .clickable(enabled = enabled) { onCheckedChange(!checked) }
            .padding(vertical = 8.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Column(modifier = Modifier.weight(1f).padding(end = 12.dp)) {
            Text(
                text = title,
                style = MaterialTheme.typography.titleSmall.copy(
                    color = if (enabled) RxInk else RxTextMuted
                )
            )
            if (!subtitle.isNullOrBlank()) {
                Spacer(Modifier.height(2.dp))
                Text(text = subtitle, style = MaterialTheme.typography.bodySmall)
            }
        }
        Switch(
            checked = checked,
            enabled = enabled,
            onCheckedChange = onCheckedChange,
            colors = SwitchDefaults.colors(
                checkedThumbColor = RxOnRed,
                checkedTrackColor = RxRed,
                checkedBorderColor = RxBorderStrong,
                uncheckedThumbColor = RxInk,
                uncheckedTrackColor = RxSurfaceElevated,
                uncheckedBorderColor = RxBorder
            )
        )
    }
}

@Composable
fun RxSliderRow(
    title: String,
    valueText: String,
    value: Float,
    valueRange: ClosedFloatingPointRange<Float>,
    onValueChange: (Float) -> Unit,
    steps: Int = 0,
    subtitle: String? = null,
    enabled: Boolean = true
) {
    Column(modifier = Modifier.fillMaxWidth().padding(vertical = 6.dp)) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Text(
                text = title,
                style = MaterialTheme.typography.titleSmall.copy(
                    color = if (enabled) RxInk else RxTextMuted
                ),
                modifier = Modifier.weight(1f).padding(end = 8.dp)
            )
            Text(
                text = valueText,
                fontFamily = RxMonoFont,
                fontSize = 13.sp,
                fontWeight = FontWeight.Bold,
                color = if (enabled) RxRedBright else RxTextMuted
            )
        }
        if (!subtitle.isNullOrBlank()) {
            Spacer(Modifier.height(2.dp))
            Text(text = subtitle, style = MaterialTheme.typography.bodySmall)
        }
        PaperRulerSlider(
            value = value,
            onValueChange = onValueChange,
            valueRange = valueRange,
            steps = steps,
            enabled = enabled
        )
    }
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun RxEditableChipList(
    title: String,
    items: List<String>,
    placeholder: String,
    onAdd: (String) -> Unit,
    onRemove: (String) -> Unit,
    subtitle: String? = null
) {
    var draft by remember { mutableStateOf("") }
    Column(modifier = Modifier.fillMaxWidth().padding(vertical = 6.dp)) {
        Text(text = title, style = MaterialTheme.typography.titleSmall)
        if (!subtitle.isNullOrBlank()) {
            Spacer(Modifier.height(2.dp))
            Text(text = subtitle, style = MaterialTheme.typography.bodySmall)
        }
        Spacer(Modifier.height(8.dp))
        if (items.isNotEmpty()) {
            FlowRow(
                horizontalArrangement = Arrangement.spacedBy(8.dp),
                verticalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                items.forEach { item ->
                    Row(
                        modifier = Modifier
                            .clip(RoundedCornerShape(6.dp))
                            .background(RxSurfaceElevated)
                            .border(1.dp, RxBorder, RoundedCornerShape(6.dp))
                            .clickable { onRemove(item) }
                            .padding(horizontal = 10.dp, vertical = 6.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(6.dp)
                    ) {
                        Text(text = item, style = MaterialTheme.typography.bodySmall.copy(color = RxInk))
                        RxIcons.CloseX(color = RxTextSecondary, size = 12.dp)
                    }
                }
            }
            Spacer(Modifier.height(8.dp))
        }
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            OutlinedTextField(
                value = draft,
                onValueChange = { draft = it },
                placeholder = { Text(placeholder, color = RxTextMuted, fontSize = 13.sp) },
                singleLine = true,
                modifier = Modifier.weight(1f),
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
                text = "Add",
                onClick = {
                    val clean = draft.trim()
                    if (clean.isNotEmpty()) {
                        onAdd(clean)
                        draft = ""
                    }
                },
                enabled = draft.trim().isNotEmpty()
            )
        }
    }
}

@Composable
fun RxDivider() {
    Canvas(
        modifier = Modifier
            .fillMaxWidth()
            .padding(vertical = 10.dp)
            .height(1.dp)
    ) {
        drawLine(
            color = RxBorder.copy(alpha = 0.35f),
            start = Offset(0f, 0f),
            end = Offset(size.width, 0f),
            strokeWidth = 1.dp.toPx(),
            pathEffect = PathEffect.dashPathEffect(floatArrayOf(10f, 6f), 0f)
        )
    }
}

@Composable
fun OverrideToggleHeader(
    label: String,
    inheritedSummary: String,
    isOverridden: Boolean,
    onToggleOverride: (Boolean) -> Unit
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .clickable { onToggleOverride(!isOverridden) }
            .padding(vertical = 6.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Column(modifier = Modifier.weight(1f).padding(end = 8.dp)) {
            Text(text = label, style = MaterialTheme.typography.titleSmall)
            Text(
                text = if (isOverridden) "Custom override active for this playlist" else "Using Global · $inheritedSummary",
                style = MaterialTheme.typography.bodySmall.copy(
                    color = if (isOverridden) RxRedBright else RxTextMuted
                )
            )
        }
        RxBadgeTag(
            text = if (isOverridden) "CUSTOM" else "GLOBAL",
            fg = if (isOverridden) RxRedBright else RxTextSecondary,
            bg = if (isOverridden) RxRedWash else RxSurfaceElevated
        )
    }
}

fun formatRelativeTime(epochMs: Long): String {
    if (epochMs <= 0L) return "Never"
    val diffMs = System.currentTimeMillis() - epochMs
    return when {
        diffMs < 60_000L -> "Just now"
        diffMs < 3_600_000L -> "${diffMs / 60_000L}m ago"
        diffMs < 86_400_000L -> "${diffMs / 3_600_000L}h ago"
        else -> SimpleDateFormat("MMM d, h:mm a", Locale.getDefault()).format(Date(epochMs))
    }
}

fun formatTimestamp(epochMs: Long): String {
    if (epochMs <= 0L) return "—"
    return SimpleDateFormat("MMM d, yyyy · h:mm a", Locale.getDefault()).format(Date(epochMs))
}

@Composable
fun RunHistoryLedgerRow(record: RunRecord, showDivider: Boolean) {
    Column(modifier = Modifier.fillMaxWidth()) {
        Column(modifier = Modifier.padding(vertical = 8.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Text(
                    text = formatTimestamp(record.completedAtEpochMs),
                    style = MaterialTheme.typography.titleSmall
                )
                PaperStamp(
                    text = if (record.success) "OK · ${record.trigger.uppercase()}" else "FAILED",
                    color = if (record.success) WeightHealthy else WeightZero,
                    bgColor = (if (record.success) WeightHealthyWash else WeightZeroWash).copy(alpha = 0.72f),
                    rotationDeg = if (record.success) -1.5f else -3f
                )
            }
            Spacer(Modifier.height(4.dp))
            if (record.success) {
                val secs = ((record.completedAtEpochMs - record.startedAtEpochMs) / 1000L).coerceAtLeast(1L)
                val customPart = if (record.customPlaylistCounts.isNotEmpty()) {
                    " · ${record.customPlaylistCounts.size} Custom"
                } else ""
                Text(
                    text = "${record.masterCount} Master · ${record.radioCount} Radio · ${record.tooMuchCount} Songs I Hear Too Much$customPart · ${record.apiCalls} API calls · ${secs}s",
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    color = RxTextSecondary
                )
            } else {
                Text(
                    text = record.errorMessage ?: "Unknown error",
                    style = MaterialTheme.typography.bodySmall.copy(color = WeightZero)
                )
            }
            if (record.warnings.isNotEmpty()) {
                Spacer(Modifier.height(3.dp))
                Text(
                    text = "${record.warnings.size} warning(s): ${record.warnings.first()}",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                )
            }
        }
        if (showDivider) {
            PaperTearDivider(compact = true)
        }
    }
}

/**
 * Buffered text field that keeps a local synchronous TextFieldValue so async DataStore
 * updates never overwrite in-progress typing or jump the cursor. Commits on a short
 * debounce, immediately on focus loss, and on dispose.
 */
@Composable
fun RxBufferedTextField(
    label: String,
    value: String,
    onValueCommit: (String) -> Unit,
    modifier: Modifier = Modifier,
    stateKey: Any = Unit,
    placeholder: String? = null,
    singleLine: Boolean = true,
    maxLines: Int = if (singleLine) 1 else 3,
    containerColor: Color = RxCanvas
) {
    var fieldValue by remember(stateKey) {
        mutableStateOf(TextFieldValue(value, TextRange(value.length)))
    }
    var isFocused by remember(stateKey) { mutableStateOf(false) }
    var lastCommitted by remember(stateKey) { mutableStateOf(value) }
    val latestCommit by rememberUpdatedState(onValueCommit)
    val latestText by rememberUpdatedState(fieldValue.text)

    // Sync external value updates only when not actively editing
    LaunchedEffect(value, isFocused) {
        if (!isFocused && value != fieldValue.text) {
            fieldValue = TextFieldValue(value, TextRange(value.length))
            lastCommitted = value
        }
    }

    // Debounced commit while typing so persistence happens cleanly without fighting the cursor
    LaunchedEffect(fieldValue.text) {
        val pending = fieldValue.text
        if (pending != lastCommitted) {
            delay(300L)
            if (pending != lastCommitted) {
                lastCommitted = pending
                latestCommit(pending)
            }
        }
    }

    // Flush any uncommitted edits when leaving this screen/composable
    DisposableEffect(stateKey) {
        onDispose {
            if (latestText != lastCommitted) {
                lastCommitted = latestText
                latestCommit(latestText)
            }
        }
    }

    OutlinedTextField(
        value = fieldValue,
        onValueChange = { next -> fieldValue = next },
        label = { Text(label, fontSize = 12.sp) },
        placeholder = placeholder?.let { hint -> { Text(hint, fontSize = 12.sp) } },
        singleLine = singleLine,
        maxLines = maxLines,
        modifier = modifier
            .fillMaxWidth()
            .onFocusChanged { focusState ->
                val wasFocused = isFocused
                isFocused = focusState.isFocused
                if (wasFocused && !focusState.isFocused && fieldValue.text != lastCommitted) {
                    lastCommitted = fieldValue.text
                    latestCommit(fieldValue.text)
                }
            },
        shape = RoundedCornerShape(6.dp),
        colors = OutlinedTextFieldDefaults.colors(
            focusedBorderColor = RxBorderStrong,
            unfocusedBorderColor = RxBorder,
            focusedTextColor = RxInk,
            unfocusedTextColor = RxInk,
            cursorColor = RxRed,
            focusedContainerColor = containerColor,
            unfocusedContainerColor = containerColor,
            focusedLabelColor = RxRedBright,
            unfocusedLabelColor = RxTextMuted
        )
    )
}
