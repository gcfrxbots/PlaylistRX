package com.playlistrx.app.ui.components

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.ScrollState
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxScope
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyListState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Slider
import androidx.compose.material3.SliderDefaults
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableFloatStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.PathEffect
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.DrawScope
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.graphicsLayer
import androidx.compose.ui.input.nestedscroll.NestedScrollConnection
import androidx.compose.ui.input.nestedscroll.NestedScrollSource
import androidx.compose.ui.input.nestedscroll.nestedScroll
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxBorderSubtle
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxIcons
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxPaperMargin
import com.playlistrx.app.ui.theme.RxPaperShadow
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxRedWash
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxTextMuted
import java.util.Locale

// Unified ruled-sheet geometry constants shared across every screen.
val PaperRuleStep: Dp = 32.dp
val PaperMarginRuleX: Dp = 18.dp
val PaperOuterFrameInset: Dp = 5.dp
val PaperContentStartPadding: Dp = 26.dp
val PaperContentEndPadding: Dp = 14.dp

private val PaperRuleInk = Color(0xFFDFD4BE)
private val PaperMarginInk = Color(0xFFE2BCBC)
private val PaperFiberDark = Color(0xFFCBBFA9)
private val PaperFiberLight = Color(0xFFFFFDF8)
private val PaperBindingShadow = Color(0xFF1C1A18)

/**
 * Scroll-locked prescription paper sheet for Column(verticalScroll = scrollState).
 * Every horizontal writing rule and procedural fiber speckle translates pixel-for-pixel
 * with the scrolled content so the entire screen behaves like a single sheet of paper.
 */
@Composable
fun RxScrollingPaperSheet(
    scrollState: ScrollState,
    modifier: Modifier = Modifier,
    content: @Composable BoxScope.() -> Unit
) {
    val scrollPx = scrollState.value.toFloat()
    PaperSheetSurface(
        scrollOffsetPx = scrollPx,
        showTopBindingShadow = scrollPx > 2f,
        modifier = modifier,
        content = content
    )
}

/**
 * Scroll-locked prescription paper sheet for LazyColumn(state = listState).
 * Tracks continuous nested-scroll deltas and snaps cleanly to 0 when the list is at top.
 */
@Composable
fun RxScrollingPaperSheet(
    listState: LazyListState,
    modifier: Modifier = Modifier,
    content: @Composable BoxScope.() -> Unit
) {
    var scrollOffsetPx by remember(listState) { mutableFloatStateOf(0f) }

    LaunchedEffect(listState, listState.firstVisibleItemIndex, listState.firstVisibleItemScrollOffset) {
        if (listState.firstVisibleItemIndex == 0 && listState.firstVisibleItemScrollOffset == 0) {
            scrollOffsetPx = 0f
        }
    }

    val nestedConnection = remember(listState) {
        object : NestedScrollConnection {
            override fun onPostScroll(
                consumed: Offset,
                available: Offset,
                source: NestedScrollSource
            ): Offset {
                scrollOffsetPx = (scrollOffsetPx - consumed.y).coerceAtLeast(0f)
                return Offset.Zero
            }
        }
    }

    val atTop = listState.firstVisibleItemIndex == 0 && listState.firstVisibleItemScrollOffset == 0
    PaperSheetSurface(
        scrollOffsetPx = scrollOffsetPx,
        showTopBindingShadow = !atTop && scrollOffsetPx > 2f,
        modifier = modifier.nestedScroll(nestedConnection),
        content = content
    )
}

@Composable
private fun PaperSheetSurface(
    scrollOffsetPx: Float,
    showTopBindingShadow: Boolean,
    modifier: Modifier = Modifier,
    content: @Composable BoxScope.() -> Unit
) {
    Box(
        modifier = modifier
            .fillMaxSize()
            .background(RxCanvas)
            .drawBehind {
                drawPrescriptionPaper(scrollOffsetPx)
            }
    ) {
        content()

        // Delicate top pad-binding edge shadow when paper scrolls underneath the top edge
        if (showTopBindingShadow) {
            Box(
                modifier = Modifier
                    .fillMaxWidth()
                    .height(6.dp)
                    .align(Alignment.TopCenter)
                    .background(
                        Brush.verticalGradient(
                            colors = listOf(
                                PaperBindingShadow.copy(alpha = 0.08f),
                                Color.Transparent
                            )
                        )
                    )
            )
        }
    }
}

private fun DrawScope.drawPrescriptionPaper(scrollOffsetPx: Float) {
    val stepPx = PaperRuleStep.toPx()
    val strokePx = 1.dp.toPx()
    val framePx = PaperOuterFrameInset.toPx()
    val marginX = PaperMarginRuleX.toPx()
    val secondaryMarginX = marginX + 2.5.dp.toPx()

    // Scroll-locked horizontal writing lines
    val phase = ((scrollOffsetPx % stepPx) + stepPx) % stepPx
    var y = stepPx - phase
    if (y < 0f) y += stepPx
    var bandIdx = ((scrollOffsetPx / stepPx).toInt())
    while (y < size.height + stepPx) {
        if (y in 0f..size.height) {
            drawLine(
                color = PaperRuleInk,
                start = Offset(framePx, y),
                end = Offset(size.width - framePx, y),
                strokeWidth = strokePx
            )
            // Subtle deterministic paper-grain speckles per band (lightweight & scroll-locked)
            drawBandFiberSpeckles(bandIdx, y, stepPx, size.width)
        }
        y += stepPx
        bandIdx += 1
    }

    // Classic double vertical red margin rule running full sheet height
    drawLine(
        color = PaperMarginInk.copy(alpha = 0.85f),
        start = Offset(marginX, 0f),
        end = Offset(marginX, size.height),
        strokeWidth = 1.dp.toPx()
    )
    drawLine(
        color = RxPaperMargin.copy(alpha = 0.42f),
        start = Offset(secondaryMarginX, 0f),
        end = Offset(secondaryMarginX, size.height),
        strokeWidth = 0.6.dp.toPx()
    )

    // Subtle printed pad outer framing rules on left and right edges
    drawLine(
        color = RxBorder.copy(alpha = 0.14f),
        start = Offset(framePx, 0f),
        end = Offset(framePx, size.height),
        strokeWidth = 0.75.dp.toPx()
    )
    drawLine(
        color = RxBorder.copy(alpha = 0.14f),
        start = Offset(size.width - framePx, 0f),
        end = Offset(size.width - framePx, size.height),
        strokeWidth = 0.75.dp.toPx()
    )
}

private fun DrawScope.drawBandFiberSpeckles(bandIdx: Int, ruleY: Float, stepPx: Float, width: Float) {
    val dotR = 0.9.dp.toPx()
    // 5 deterministic pseudo-random speckles per ruled band — zero allocation.
    for (k in 0 until 5) {
        val seed = (bandIdx * 73856093) xor (k * 19349663)
        val u = ((seed and 0x7FFF) / 32767f)
        val v = (((seed shr 8) and 0x7FFF) / 32767f)
        val px = 10f + u * (width - 20f)
        val py = ruleY - v * stepPx
        if (py in 0f..size.height) {
            drawCircle(
                color = if (k % 2 == 0) PaperFiberDark.copy(alpha = 0.24f) else PaperFiberLight.copy(alpha = 0.35f),
                radius = dotR,
                center = Offset(px, py)
            )
        }
    }
}

/**
 * Printed prescription-pad letterhead that sits right on the ruled paper and scrolls with it.
 */
@Composable
fun PaperLetterhead(
    title: String,
    subtitle: String,
    stampCode: String,
    modifier: Modifier = Modifier,
    showMonogram: Boolean = true,
    trailing: (@Composable () -> Unit)? = null
) {
    Column(modifier = modifier.fillMaxWidth()) {
        // Double top ink + red rule
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .height(2.5.dp)
                .background(RxInk)
        )
        Spacer(Modifier.height(2.dp))
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .height(1.5.dp)
                .background(RxRed)
        )

        Spacer(Modifier.height(10.dp))

        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(10.dp),
                modifier = Modifier.weight(1f)
            ) {
                if (showMonogram) {
                    Box(
                        modifier = Modifier
                            .size(40.dp)
                            .clip(RoundedCornerShape(5.dp))
                            .background(RxSurface.copy(alpha = 0.72f))
                            .border(1.dp, RxBorder, RoundedCornerShape(5.dp)),
                        contentAlignment = Alignment.Center
                    ) {
                        RxIcons.RxMonogram(size = 28.dp)
                    }
                }
                Column(modifier = Modifier.weight(1f)) {
                    Text(
                        text = title,
                        style = MaterialTheme.typography.headlineMedium.copy(
                            fontSize = 21.sp,
                            letterSpacing = 0.4.sp
                        ),
                        maxLines = 1
                    )
                    Text(
                        text = subtitle,
                        style = MaterialTheme.typography.labelSmall.copy(
                            color = RxTextMuted,
                            fontSize = 11.sp
                        ),
                        maxLines = 1
                    )
                }
            }

            Spacer(Modifier.width(8.dp))

            if (trailing != null) {
                trailing()
            } else {
                Text(
                    text = stampCode,
                    fontFamily = RxMonoFont,
                    fontSize = 10.sp,
                    fontWeight = FontWeight.Bold,
                    color = RxRedBright,
                    letterSpacing = 0.8.sp
                )
            }
        }

        Spacer(Modifier.height(8.dp))

        // Crisp double bottom letterhead divider
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .height(1.dp)
                .background(RxBorder.copy(alpha = 0.65f))
        )
        Spacer(Modifier.height(2.dp))
        PaperTearDivider(compact = true)
    }
}

/**
 * Translucent printed-form box placed inside the ruled paper sheet so the horizontal
 * writing lines softly breathe through rather than being covered by heavy opaque cards.
 */
@Composable
fun PaperFormBox(
    modifier: Modifier = Modifier,
    accentBorder: Boolean = false,
    fillAlpha: Float = 0.44f,
    showRegistrationTicks: Boolean = accentBorder,
    content: @Composable ColumnScope.() -> Unit
) {
    val cornerDp = 4.dp
    Box(
        modifier = modifier
            .fillMaxWidth()
            .padding(end = 2.dp, bottom = 2.dp)
            .drawBehind {
                val offset = 1.5.dp.toPx()
                drawRoundRect(
                    color = RxPaperShadow.copy(alpha = 0.55f),
                    topLeft = Offset(offset, offset),
                    size = Size(size.width, size.height),
                    cornerRadius = CornerRadius(cornerDp.toPx(), cornerDp.toPx())
                )
            }
    ) {
        Surface(
            modifier = Modifier.fillMaxWidth(),
            shape = RoundedCornerShape(cornerDp),
            color = RxSurface.copy(alpha = fillAlpha),
            border = BorderStroke(1.dp, RxBorder.copy(alpha = 0.78f))
        ) {
            Box(modifier = Modifier.fillMaxWidth()) {
                Column(modifier = Modifier.fillMaxWidth()) {
                    if (accentBorder) {
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(2.5.dp)
                                .background(RxInk)
                        )
                        Spacer(Modifier.height(1.5.dp))
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(1.5.dp)
                                .background(RxRed)
                        )
                    }
                    Column(
                        modifier = Modifier.padding(14.dp),
                        content = content
                    )
                }

                if (showRegistrationTicks) {
                    Canvas(modifier = Modifier.matchParentSize()) {
                        val tick = 7.dp.toPx()
                        val inset = 4.dp.toPx()
                        val c = RxRed.copy(alpha = 0.45f)
                        val sw = 1.dp.toPx()
                        // Bottom-left registration bracket
                        drawLine(c, Offset(inset, size.height - inset), Offset(inset + tick, size.height - inset), sw)
                        drawLine(c, Offset(inset, size.height - inset), Offset(inset, size.height - inset - tick), sw)
                        // Bottom-right registration bracket
                        drawLine(c, Offset(size.width - inset, size.height - inset), Offset(size.width - inset - tick, size.height - inset), sw)
                        drawLine(c, Offset(size.width - inset, size.height - inset), Offset(size.width - inset, size.height - inset - tick), sw)
                    }
                }
            }
        }
    }
}

/**
 * Printed section heading with ink top rule, uppercase red mono label, and subtle dashed tear rule below.
 */
@Composable
fun PaperSectionRule(
    title: String,
    subtitle: String? = null,
    modifier: Modifier = Modifier,
    trailing: (@Composable () -> Unit)? = null
) {
    Column(modifier = modifier.fillMaxWidth()) {
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .height(1.5.dp)
                .background(RxInk.copy(alpha = 0.72f))
        )
        Spacer(Modifier.height(6.dp))
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Row(
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.spacedBy(6.dp),
                modifier = Modifier.weight(1f)
            ) {
                Box(
                    modifier = Modifier
                        .width(3.dp)
                        .height(13.dp)
                        .background(RxRed)
                )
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
                        Text(text = subtitle, style = MaterialTheme.typography.bodySmall)
                    }
                }
            }
            trailing?.invoke()
        }
        Spacer(Modifier.height(4.dp))
        PaperTearDivider(compact = true)
    }
}

/**
 * Rubber-stamp ink badge with subtle tilt for playful prescription-pad flair.
 */
@Composable
fun PaperStamp(
    text: String,
    modifier: Modifier = Modifier,
    color: Color = RxRedBright,
    bgColor: Color = RxRedWash.copy(alpha = 0.55f),
    rotationDeg: Float = -3f,
    doubleBorder: Boolean = false
) {
    Box(
        modifier = modifier
            .graphicsLayer { rotationZ = rotationDeg }
            .clip(RoundedCornerShape(3.dp))
            .background(bgColor)
            .border(1.2.dp, color.copy(alpha = 0.85f), RoundedCornerShape(3.dp))
            .then(
                if (doubleBorder) {
                    Modifier
                        .padding(1.5.dp)
                        .border(0.6.dp, color.copy(alpha = 0.55f), RoundedCornerShape(2.dp))
                } else Modifier
            )
            .padding(horizontal = 6.dp, vertical = 2.dp)
    ) {
        Text(
            text = text.uppercase(Locale.US),
            fontFamily = RxMonoFont,
            fontSize = 9.sp,
            fontWeight = FontWeight.ExtraBold,
            letterSpacing = 0.9.sp,
            color = color
        )
    }
}

/**
 * Slider styled with crisp printed ruler tick marks underneath.
 */
@Composable
fun PaperRulerSlider(
    value: Float,
    onValueChange: (Float) -> Unit,
    valueRange: ClosedFloatingPointRange<Float>,
    modifier: Modifier = Modifier,
    steps: Int = 0,
    enabled: Boolean = true,
    tickCount: Int = 12
) {
    Column(modifier = modifier.fillMaxWidth()) {
        Slider(
            value = value.coerceIn(valueRange.start, valueRange.endInclusive),
            onValueChange = onValueChange,
            valueRange = valueRange,
            steps = steps,
            enabled = enabled,
            colors = SliderDefaults.colors(
                thumbColor = RxRed,
                activeTrackColor = RxRed,
                inactiveTrackColor = RxBorderSubtle
            )
        )
        Canvas(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 10.dp)
                .height(8.dp)
        ) {
            val count = tickCount.coerceAtLeast(4)
            val tickColor = if (enabled) RxBorder.copy(alpha = 0.48f) else RxBorderSubtle
            for (i in 0..count) {
                val x = (i.toFloat() / count.toFloat()) * size.width
                val tall = i == 0 || i == count || i == count / 2 || i % 4 == 0
                val h = if (tall) size.height else size.height * 0.5f
                drawLine(
                    color = tickColor,
                    start = Offset(x, 0f),
                    end = Offset(x, h),
                    strokeWidth = if (tall) 1.dp.toPx() else 0.75.dp.toPx()
                )
            }
        }
    }
}

/**
 * Classic dotted/perforated tear-off divider line across the paper.
 */
@Composable
fun PaperTearDivider(
    modifier: Modifier = Modifier,
    compact: Boolean = false
) {
    Canvas(
        modifier = modifier
            .fillMaxWidth()
            .padding(vertical = if (compact) 3.dp else 8.dp)
            .height(1.dp)
    ) {
        drawLine(
            color = RxBorder.copy(alpha = 0.34f),
            start = Offset(0f, 0f),
            end = Offset(size.width, 0f),
            strokeWidth = 1.dp.toPx(),
            cap = StrokeCap.Round,
            pathEffect = PathEffect.dashPathEffect(floatArrayOf(8f, 6f), 0f)
        )
    }
}

/**
 * Decorative jagged perforation line separating major regions on the prescription sheet.
 */
@Composable
fun PaperJaggedRule(
    modifier: Modifier = Modifier,
    color: Color = RxBorder.copy(alpha = 0.28f)
) {
    Canvas(
        modifier = modifier
            .fillMaxWidth()
            .padding(vertical = 6.dp)
            .height(6.dp)
    ) {
        val toothW = 8.dp.toPx()
        val path = Path().apply {
            moveTo(0f, size.height)
            var x = 0f
            var up = true
            while (x < size.width) {
                val nextX = (x + toothW / 2f).coerceAtMost(size.width)
                lineTo(nextX, if (up) 0f else size.height)
                x = nextX
                up = !up
            }
        }
        drawPath(path, color = color, style = Stroke(width = 0.9.dp.toPx()))
    }
}

/**
 * Printed signature footer at the bottom of a prescription sheet.
 */
@Composable
fun PaperSignatureFooter(
    label: String = "READ-ONLY SOURCES",
    formCode: String = "FORM PRX-03",
    modifier: Modifier = Modifier
) {
    Column(
        modifier = modifier
            .fillMaxWidth()
            .padding(top = 12.dp, bottom = 10.dp)
    ) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            verticalAlignment = Alignment.Bottom,
            horizontalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Text(
                text = "℞",
                fontFamily = RxMonoFont,
                fontSize = 15.sp,
                fontWeight = FontWeight.Bold,
                color = RxRedBright
            )
            Box(
                modifier = Modifier
                    .weight(1f)
                    .padding(bottom = 3.dp)
                    .height(1.dp)
                    .background(RxBorder.copy(alpha = 0.55f))
            )
            Text(
                text = label.uppercase(Locale.US),
                fontFamily = RxMonoFont,
                fontSize = 9.sp,
                fontWeight = FontWeight.SemiBold,
                letterSpacing = 0.9.sp,
                color = RxTextMuted
            )
        }
        Spacer(Modifier.height(4.dp))
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceBetween
        ) {
            Text(
                text = "THE FIX YOUR PLAYLIST NEEDS",
                fontFamily = RxMonoFont,
                fontSize = 8.sp,
                letterSpacing = 0.8.sp,
                color = RxTextMuted.copy(alpha = 0.78f),
                modifier = Modifier.padding(start = 18.dp)
            )
            Text(
                text = formCode,
                fontFamily = RxMonoFont,
                fontSize = 8.sp,
                letterSpacing = 0.8.sp,
                color = RxTextMuted.copy(alpha = 0.78f)
            )
        }
    }
}
