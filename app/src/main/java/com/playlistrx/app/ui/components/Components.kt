package com.playlistrx.app.ui.components

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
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
import androidx.compose.material3.HorizontalDivider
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
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.R
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.domain.WeightCalculator
import com.playlistrx.app.domain.WeightEvaluation
import com.playlistrx.app.ui.theme.PharmacyIcons
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderStrong
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedTintBorder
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
import com.playlistrx.app.ui.theme.WeightOverdose
import com.playlistrx.app.ui.theme.WeightOverdoseWash
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

fun ManagedPlaylistRole.coverDrawableRes(): Int = when (this) {
    ManagedPlaylistRole.MASTER -> R.drawable.cover_master
    ManagedPlaylistRole.RADIO -> R.drawable.cover_radio
    ManagedPlaylistRole.TOO_MUCH -> R.drawable.cover_too_much
}

fun weightColors(weight: Float, isBlacklisted: Boolean): Pair<Color, Color> = when {
    isBlacklisted || weight <= 0f -> WeightOverdose to WeightOverdoseWash
    weight < 4f -> WeightFatigue to WeightFatigueWash
    weight < 8f -> WeightModerate to WeightModerateWash
    else -> WeightHealthy to WeightHealthyWash
}

@Composable
fun RxCard(
    modifier: Modifier = Modifier,
    accentBorder: Boolean = false,
    content: @Composable ColumnScope.() -> Unit
) {
    Surface(
        modifier = modifier.fillMaxWidth(),
        shape = RoundedCornerShape(16.dp),
        color = RxSurface,
        border = BorderStroke(1.dp, if (accentBorder) RxRedTintBorder else RxBorder)
    ) {
        Column(modifier = Modifier.padding(16.dp), content = content)
    }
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
                    letterSpacing = 1.2.sp,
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
fun WeightCapsuleBadge(
    evaluation: WeightEvaluation,
    modifier: Modifier = Modifier
) {
    val (fg, bg) = weightColors(evaluation.finalWeight, evaluation.isBlacklisted)
    val label = if (evaluation.isBlacklisted) "BLK" else WeightCalculator.trimNum(evaluation.finalWeight)
    Row(
        modifier = modifier
            .clip(CircleShape)
            .background(bg)
            .border(1.dp, fg.copy(alpha = 0.45f), CircleShape)
            .padding(horizontal = 9.dp, vertical = 4.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(4.dp)
    ) {
        Box(
            modifier = Modifier
                .size(6.dp)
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
fun RxBadgePill(
    text: String,
    modifier: Modifier = Modifier,
    fg: Color = RxRedBright,
    bg: Color = RxRedWash
) {
    Box(
        modifier = modifier
            .clip(CircleShape)
            .background(bg)
            .border(1.dp, fg.copy(alpha = 0.35f), CircleShape)
            .padding(horizontal = 8.dp, vertical = 3.dp)
    ) {
        Text(
            text = text,
            fontFamily = RxMonoFont,
            fontSize = 10.sp,
            fontWeight = FontWeight.SemiBold,
            color = fg,
            letterSpacing = 0.4.sp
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
        modifier = modifier.height(48.dp),
        shape = CircleShape,
        colors = ButtonDefaults.buttonColors(
            containerColor = RxRed,
            contentColor = RxCream,
            disabledContainerColor = RxSurfaceElevated,
            disabledContentColor = RxTextMuted
        )
    ) {
        Text(text = text, style = MaterialTheme.typography.labelLarge.copy(fontWeight = FontWeight.Bold))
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
        modifier = modifier.height(44.dp),
        shape = CircleShape,
        border = BorderStroke(1.dp, RxBorderStrong),
        colors = ButtonDefaults.outlinedButtonColors(contentColor = RxCream)
    ) {
        Text(text = text, style = MaterialTheme.typography.labelLarge)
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
                    color = if (enabled) RxCream else RxTextMuted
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
                checkedThumbColor = RxCream,
                checkedTrackColor = RxRed,
                uncheckedThumbColor = RxTextSecondary,
                uncheckedTrackColor = RxSurfaceElevated,
                uncheckedBorderColor = RxBorderStrong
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
                    color = if (enabled) RxCream else RxTextMuted
                )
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
        Slider(
            value = value.coerceIn(valueRange.start, valueRange.endInclusive),
            onValueChange = onValueChange,
            valueRange = valueRange,
            steps = steps,
            enabled = enabled,
            colors = SliderDefaults.colors(
                thumbColor = RxCream,
                activeTrackColor = RxRedBright,
                inactiveTrackColor = RxBorderStrong
            )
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
                            .clip(CircleShape)
                            .background(RxSurfaceElevated)
                            .border(1.dp, RxBorderStrong, CircleShape)
                            .clickable { onRemove(item) }
                            .padding(horizontal = 10.dp, vertical = 6.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(6.dp)
                    ) {
                        Text(text = item, style = MaterialTheme.typography.bodySmall.copy(color = RxCream))
                        PharmacyIcons.CloseX(color = RxTextSecondary, size = 12.dp)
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
    HorizontalDivider(
        modifier = Modifier.padding(vertical = 8.dp),
        thickness = 1.dp,
        color = RxBorder
    )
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
                text = if (isOverridden) "Custom override active" else "Inherited · $inheritedSummary",
                style = MaterialTheme.typography.bodySmall.copy(
                    color = if (isOverridden) RxRedBright else RxTextMuted
                )
            )
        }
        RxBadgePill(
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
