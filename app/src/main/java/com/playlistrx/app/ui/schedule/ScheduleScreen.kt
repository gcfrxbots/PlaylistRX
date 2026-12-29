package com.playlistrx.app.ui.schedule

import android.app.TimePickerDialog
import androidx.compose.foundation.BorderStroke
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
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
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
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.domain.AppCacheState
import com.playlistrx.app.domain.AppSettings
import com.playlistrx.app.domain.ProcessingProgress
import com.playlistrx.app.domain.RunRecord
import com.playlistrx.app.domain.ScheduleFrequency
import com.playlistrx.app.ui.components.RxBadgePill
import com.playlistrx.app.ui.components.RxCard
import com.playlistrx.app.ui.components.RxDivider
import com.playlistrx.app.ui.components.RxPrimaryButton
import com.playlistrx.app.ui.components.RxSectionHeader
import com.playlistrx.app.ui.components.RxSliderRow
import com.playlistrx.app.ui.components.RxToggleRow
import com.playlistrx.app.ui.components.formatTimestamp
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary
import com.playlistrx.app.ui.theme.WeightHealthy
import com.playlistrx.app.ui.theme.WeightHealthyWash
import com.playlistrx.app.ui.theme.WeightOverdose
import com.playlistrx.app.ui.theme.WeightOverdoseWash
import com.playlistrx.app.worker.RefillScheduler
import java.time.LocalTime
import java.time.format.DateTimeFormatter
import kotlin.math.roundToInt

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun ScheduleScreen(
    settings: AppSettings,
    cache: AppCacheState,
    processing: ProcessingProgress,
    onUpdateSettings: ((AppSettings) -> AppSettings) -> Unit,
    onRunNow: () -> Unit
) {
    val context = LocalContext.current
    val sch = settings.schedule
    val formattedTime = LocalTime.of(sch.hourOfDay.coerceIn(0, 23), sch.minuteOfHour.coerceIn(0, 59))
        .format(DateTimeFormatter.ofPattern("h:mm a"))

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas),
        contentPadding = PaddingValues(horizontal = 16.dp, vertical = 14.dp),
        verticalArrangement = Arrangement.spacedBy(14.dp)
    ) {
        item {
            Column {
                Text("Refill Schedule", style = MaterialTheme.typography.headlineMedium)
                Spacer(Modifier.height(2.dp))
                Text(
                    "Automatic background refills powered by Android WorkManager.",
                    style = MaterialTheme.typography.bodySmall
                )
            }
        }

        // Next refill status card
        item {
            RxCard(accentBorder = true) {
                Text(
                    text = "℞  NEXT SCHEDULED REFILL",
                    fontFamily = RxMonoFont,
                    fontSize = 10.sp,
                    fontWeight = FontWeight.Bold,
                    letterSpacing = 1.sp,
                    color = RxRedBright
                )
                Spacer(Modifier.height(6.dp))
                Text(
                    text = RefillScheduler.formatNextRunLabel(sch),
                    style = MaterialTheme.typography.headlineMedium
                )
                Spacer(Modifier.height(12.dp))
                if (processing.isRunning) {
                    Text(
                        text = "${processing.stage} · ${processing.detail}",
                        style = MaterialTheme.typography.bodySmall.copy(color = RxCream)
                    )
                    Spacer(Modifier.height(6.dp))
                    LinearProgressIndicator(
                        progress = { processing.percent.coerceIn(0.02f, 1f) },
                        modifier = Modifier.fillMaxWidth().height(6.dp).clip(CircleShape),
                        color = RxRedBright,
                        trackColor = RxSurfaceElevated
                    )
                    Spacer(Modifier.height(10.dp))
                }
                RxPrimaryButton(
                    text = if (processing.isRunning) "Dispensing…" else "Run Refill Now",
                    onClick = onRunNow,
                    enabled = !processing.isRunning,
                    modifier = Modifier.fillMaxWidth()
                )
            }
        }

        // Schedule settings
        item {
            RxCard {
                RxSectionHeader("Automation Rules")
                Spacer(Modifier.height(6.dp))
                RxToggleRow(
                    title = "Enable Automatic Refills",
                    subtitle = "Runs quietly in the background even when the app is closed.",
                    checked = sch.enabled,
                    onCheckedChange = { c -> onUpdateSettings { it.copy(schedule = it.schedule.copy(enabled = c)) } }
                )
                RxDivider()
                Text("Frequency", style = MaterialTheme.typography.titleSmall)
                Spacer(Modifier.height(8.dp))
                FlowRow(
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    ScheduleFrequency.entries.forEach { freq ->
                        val active = sch.frequency == freq
                        Box(
                            modifier = Modifier
                                .clip(CircleShape)
                                .background(if (active) RxRedWash else RxCanvas)
                                .border(1.dp, if (active) RxRedBright else RxBorder, CircleShape)
                                .clickable {
                                    onUpdateSettings { it.copy(schedule = it.schedule.copy(frequency = freq)) }
                                }
                                .padding(horizontal = 12.dp, vertical = 7.dp)
                        ) {
                            Text(
                                text = freq.label,
                                fontFamily = RxMonoFont,
                                fontSize = 11.sp,
                                color = if (active) RxRedBright else RxTextSecondary
                            )
                        }
                    }
                }
                Spacer(Modifier.height(12.dp))
                if (sch.frequency == ScheduleFrequency.CUSTOM_HOURS) {
                    RxSliderRow(
                        title = "Interval (hours)",
                        valueText = "Every ${sch.customIntervalHours}h",
                        value = sch.customIntervalHours.toFloat(),
                        valueRange = 2f..168f,
                        onValueChange = { v ->
                            onUpdateSettings {
                                it.copy(schedule = it.schedule.copy(customIntervalHours = v.roundToInt()))
                            }
                        }
                    )
                } else {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(12.dp))
                            .background(RxCanvas)
                            .border(1.dp, RxBorder, RoundedCornerShape(12.dp))
                            .clickable {
                                TimePickerDialog(
                                    context,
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
                            .padding(horizontal = 14.dp, vertical = 12.dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Column {
                            Text("Refill Time", style = MaterialTheme.typography.titleSmall)
                            Text("Default is 3:00 AM daily", style = MaterialTheme.typography.bodySmall)
                        }
                        Text(
                            text = formattedTime,
                            fontFamily = RxMonoFont,
                            fontSize = 15.sp,
                            fontWeight = FontWeight.Bold,
                            color = RxRedBright
                        )
                    }
                }
                RxDivider()
                RxToggleRow(
                    title = "Wi-Fi Only",
                    subtitle = "Wait for an unmetered network before running.",
                    checked = sch.requireUnmeteredNetwork,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(schedule = it.schedule.copy(requireUnmeteredNetwork = c)) }
                    }
                )
                RxToggleRow(
                    title = "Require Battery Not Low",
                    checked = sch.requireBatteryNotLow,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(schedule = it.schedule.copy(requireBatteryNotLow = c)) }
                    }
                )
                RxToggleRow(
                    title = "Only While Charging",
                    checked = sch.requireCharging,
                    onCheckedChange = { c ->
                        onUpdateSettings { it.copy(schedule = it.schedule.copy(requireCharging = c)) }
                    }
                )
            }
        }

        // Live Dispensing Log
        val activeLogs = if (processing.isRunning && processing.logs.isNotEmpty()) processing.logs else cache.lastLogLines
        if (activeLogs.isNotEmpty()) {
            item {
                RxCard {
                    RxSectionHeader("Dispensing Log", "${activeLogs.size} lines")
                    Spacer(Modifier.height(8.dp))
                    Column(
                        modifier = Modifier
                            .fillMaxWidth()
                            .clip(RoundedCornerShape(10.dp))
                            .background(RxCanvas)
                            .border(1.dp, RxBorder, RoundedCornerShape(10.dp))
                            .padding(10.dp),
                        verticalArrangement = Arrangement.spacedBy(3.dp)
                    ) {
                        activeLogs.takeLast(14).forEach { line ->
                            Text(
                                text = line,
                                fontFamily = RxMonoFont,
                                fontSize = 10.sp,
                                color = RxTextSecondary
                            )
                        }
                    }
                }
            }
        }

        // Refill History
        item {
            RxSectionHeader("Refill History", "${cache.runHistory.size} recorded runs")
        }
        if (cache.runHistory.isEmpty()) {
            item {
                RxCard {
                    Text("No refills yet", style = MaterialTheme.typography.titleSmall)
                    Text(
                        "Tap Run Refill Now above to dispense your first prescription.",
                        style = MaterialTheme.typography.bodySmall
                    )
                }
            }
        } else {
            items(cache.runHistory, key = { it.id }) { record ->
                RunHistoryCard(record)
            }
        }
    }
}

@Composable
private fun RunHistoryCard(record: RunRecord) {
    Surface(
        modifier = Modifier.fillMaxWidth(),
        shape = RoundedCornerShape(14.dp),
        color = RxSurface,
        border = BorderStroke(1.dp, RxBorder)
    ) {
        Column(modifier = Modifier.padding(14.dp)) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Text(
                    text = formatTimestamp(record.completedAtEpochMs),
                    style = MaterialTheme.typography.titleSmall
                )
                RxBadgePill(
                    text = if (record.success) "OK · ${record.trigger.uppercase()}" else "FAILED",
                    fg = if (record.success) WeightHealthy else WeightOverdose,
                    bg = if (record.success) WeightHealthyWash else WeightOverdoseWash
                )
            }
            Spacer(Modifier.height(6.dp))
            if (record.success) {
                val secs = ((record.completedAtEpochMs - record.startedAtEpochMs) / 1000L).coerceAtLeast(1L)
                Text(
                    text = "${record.masterCount} Master · ${record.radioCount} Radio · ${record.tooMuchCount} Too Much · ${record.apiCalls} API calls · ${secs}s",
                    fontFamily = RxMonoFont,
                    fontSize = 11.sp,
                    color = RxTextSecondary
                )
            } else {
                Text(
                    text = record.errorMessage ?: "Unknown error",
                    style = MaterialTheme.typography.bodySmall.copy(color = WeightOverdose)
                )
            }
            if (record.warnings.isNotEmpty()) {
                Spacer(Modifier.height(4.dp))
                Text(
                    text = "${record.warnings.size} warning(s): ${record.warnings.first()}",
                    style = MaterialTheme.typography.bodySmall.copy(color = RxTextMuted)
                )
            }
        }
    }
}
