package com.playlistrx.app.ui.theme

import androidx.compose.foundation.Canvas
import androidx.compose.foundation.layout.size
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.StrokeJoin
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp

/**
 * Playful hand-inked notebook & music icons drawn with organic rounded strokes.
 * Zero pill or medical imagery — keeps PlaylistRX fun and unmistakable as a music app.
 */
object RxIcons {

    @Composable
    fun RxMonogram(
        modifier: Modifier = Modifier,
        size: Dp = 24.dp,
        pColor: Color = Color(0xFFDE5866),
        rLegColor: Color = Color(0xFFC41E2E),
        xStrokeColor: Color = Color(0xFF941623)
    ) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val stroke = Stroke(width = w * 0.105f, cap = StrokeCap.Round, join = StrokeJoin.Round)

            val ox = -w * 0.01f
            val oy = -h * 0.02f

            val legStart = Offset(w * 0.43f + ox, h * 0.48f + oy)
            val legEnd = Offset(w * 0.78f + ox, h * 0.84f + oy)

            // 1. X cross-stroke (deepest oxblood red, bottom layer)
            drawLine(
                color = xStrokeColor,
                start = Offset(w * 0.78f + ox, h * 0.56f + oy),
                end = Offset(w * 0.52f + ox, h * 0.84f + oy),
                strokeWidth = stroke.width,
                cap = StrokeCap.Round
            )

            // 2. R diagonal leg (Sample 2: gradient from P color into X color, holding X color past intersection)
            val legBrush = Brush.linearGradient(
                colorStops = arrayOf(
                    0.0f to pColor,
                    0.64f to xStrokeColor,
                    1.0f to xStrokeColor
                ),
                start = legStart,
                end = legEnd
            )
            drawLine(
                brush = legBrush,
                start = legStart,
                end = legEnd,
                strokeWidth = stroke.width,
                cap = StrokeCap.Round
            )

            // 3. P stem + rounded bowl (slightly lighter red, top layer)
            val pPath = Path().apply {
                moveTo(w * 0.24f + ox, h * 0.72f + oy)
                lineTo(w * 0.24f + ox, h * 0.20f + oy)
                lineTo(w * 0.50f + ox, h * 0.20f + oy)
                cubicTo(
                    w * 0.68f + ox, h * 0.20f + oy,
                    w * 0.68f + ox, h * 0.48f + oy,
                    w * 0.50f + ox, h * 0.48f + oy
                )
                lineTo(w * 0.24f + ox, h * 0.48f + oy)
            }
            drawPath(pPath, color = pColor, style = stroke)
        }
    }

    @Composable
    fun PlaylistStack(color: Color, modifier: Modifier = Modifier, size: Dp = 22.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)
            // Back stacked card edge
            drawLine(color, Offset(w * 0.28f, h * 0.16f), Offset(w * 0.78f, h * 0.16f), sw * 0.85f, StrokeCap.Round)
            // Front playlist sheet
            drawRoundRect(
                color = color,
                topLeft = Offset(w * 0.18f, h * 0.26f),
                size = Size(w * 0.64f, h * 0.60f),
                cornerRadius = CornerRadius(w * 0.08f, w * 0.08f),
                style = stroke
            )
            // Song rows + tiny note dot
            drawLine(color, Offset(w * 0.30f, h * 0.44f), Offset(w * 0.70f, h * 0.44f), sw * 0.85f, StrokeCap.Round)
            drawLine(color, Offset(w * 0.30f, h * 0.58f), Offset(w * 0.62f, h * 0.58f), sw * 0.85f, StrokeCap.Round)
            drawLine(color, Offset(w * 0.30f, h * 0.72f), Offset(w * 0.52f, h * 0.72f), sw * 0.85f, StrokeCap.Round)
            drawCircle(color = color, radius = w * 0.055f, center = Offset(w * 0.67f, h * 0.70f))
        }
    }

    @Composable
    fun NotebookHome(color: Color, modifier: Modifier = Modifier, size: Dp = 22.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)
            drawRoundRect(
                color = color,
                topLeft = Offset(w * 0.20f, h * 0.14f),
                size = Size(w * 0.60f, h * 0.72f),
                cornerRadius = CornerRadius(w * 0.09f, w * 0.09f),
                style = stroke
            )
            // Three little notepad lines
            drawLine(color, Offset(w * 0.34f, h * 0.36f), Offset(w * 0.66f, h * 0.36f), sw * 0.9f, StrokeCap.Round)
            drawLine(color, Offset(w * 0.34f, h * 0.52f), Offset(w * 0.66f, h * 0.52f), sw * 0.9f, StrokeCap.Round)
            drawLine(color, Offset(w * 0.34f, h * 0.68f), Offset(w * 0.54f, h * 0.68f), sw * 0.9f, StrokeCap.Round)
        }
    }

    @Composable
    fun WeightScale(color: Color, modifier: Modifier = Modifier, size: Dp = 22.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)

            // Center stand & base
            drawLine(color, Offset(w * 0.50f, h * 0.20f), Offset(w * 0.50f, h * 0.82f), sw, StrokeCap.Round)
            drawLine(color, Offset(w * 0.30f, h * 0.82f), Offset(w * 0.70f, h * 0.82f), sw, StrokeCap.Round)
            // Slightly tilted playful balance beam
            drawLine(color, Offset(w * 0.18f, h * 0.34f), Offset(w * 0.82f, h * 0.26f), sw, StrokeCap.Round)
            // Left pan strings & dish
            drawLine(color, Offset(w * 0.22f, h * 0.34f), Offset(w * 0.14f, h * 0.56f), sw * 0.75f, StrokeCap.Round)
            drawLine(color, Offset(w * 0.22f, h * 0.34f), Offset(w * 0.30f, h * 0.56f), sw * 0.75f, StrokeCap.Round)
            drawArc(
                color = color,
                startAngle = 0f,
                sweepAngle = 180f,
                useCenter = false,
                topLeft = Offset(w * 0.10f, h * 0.50f),
                size = Size(w * 0.24f, h * 0.16f),
                style = stroke
            )
            // Right pan strings & dish
            drawLine(color, Offset(w * 0.78f, h * 0.26f), Offset(w * 0.70f, h * 0.48f), sw * 0.75f, StrokeCap.Round)
            drawLine(color, Offset(w * 0.78f, h * 0.26f), Offset(w * 0.86f, h * 0.48f), sw * 0.75f, StrokeCap.Round)
            drawArc(
                color = color,
                startAngle = 0f,
                sweepAngle = 180f,
                useCenter = false,
                topLeft = Offset(w * 0.66f, h * 0.42f),
                size = Size(w * 0.24f, h * 0.16f),
                style = stroke
            )
        }
    }

    @Composable
    fun FrequencyClock(color: Color, modifier: Modifier = Modifier, size: Dp = 22.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)

            drawArc(
                color = color,
                startAngle = -55f,
                sweepAngle = 315f,
                useCenter = false,
                topLeft = Offset(w * 0.17f, h * 0.17f),
                size = Size(w * 0.66f, h * 0.66f),
                style = stroke
            )
            val arrow = Path().apply {
                moveTo(w * 0.62f, h * 0.11f)
                lineTo(w * 0.72f, h * 0.24f)
                lineTo(w * 0.56f, h * 0.26f)
            }
            drawPath(arrow, color = color, style = stroke)
            drawLine(color, Offset(w * 0.50f, h * 0.50f), Offset(w * 0.50f, h * 0.31f), sw, StrokeCap.Round)
            drawLine(color, Offset(w * 0.50f, h * 0.50f), Offset(w * 0.66f, h * 0.50f), sw, StrokeCap.Round)
        }
    }

    @Composable
    fun MixerSliders(color: Color, modifier: Modifier = Modifier, size: Dp = 22.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val rows = listOf(0.28f to 0.36f, 0.50f to 0.66f, 0.72f to 0.44f)
            for ((yFrac, knobX) in rows) {
                val y = h * yFrac
                drawLine(color, Offset(w * 0.16f, y), Offset(w * 0.84f, y), sw, StrokeCap.Round)
                drawCircle(color = RxCanvas, radius = w * 0.115f, center = Offset(w * knobX, y))
                drawCircle(color = color, radius = w * 0.095f, center = Offset(w * knobX, y), style = Stroke(sw))
            }
        }
    }

    @Composable
    fun MusicNote(color: Color, modifier: Modifier = Modifier, size: Dp = 18.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.11f
            drawCircle(color = color, radius = w * 0.14f, center = Offset(w * 0.36f, h * 0.72f))
            drawLine(color, Offset(w * 0.48f, h * 0.72f), Offset(w * 0.48f, h * 0.22f), sw, StrokeCap.Round)
            val flag = Path().apply {
                moveTo(w * 0.48f, h * 0.22f)
                cubicTo(w * 0.72f, h * 0.26f, w * 0.76f, h * 0.42f, w * 0.68f, h * 0.50f)
            }
            drawPath(flag, color = color, style = Stroke(sw, cap = StrokeCap.Round))
        }
    }

    @Composable
    fun BackArrow(color: Color, modifier: Modifier = Modifier, size: Dp = 22.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.095f
            val p = Path().apply {
                moveTo(w * 0.60f, h * 0.22f)
                lineTo(w * 0.30f, h * 0.50f)
                lineTo(w * 0.60f, h * 0.78f)
            }
            drawPath(p, color = color, style = Stroke(sw, cap = StrokeCap.Round, join = StrokeJoin.Round))
            drawLine(color, Offset(w * 0.32f, h * 0.50f), Offset(w * 0.78f, h * 0.50f), sw, StrokeCap.Round)
        }
    }

    @Composable
    fun ChevronRight(color: Color, modifier: Modifier = Modifier, size: Dp = 18.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val p = Path().apply {
                moveTo(w * 0.36f, h * 0.24f)
                lineTo(w * 0.64f, h * 0.50f)
                lineTo(w * 0.36f, h * 0.76f)
            }
            drawPath(p, color = color, style = Stroke(w * 0.10f, cap = StrokeCap.Round, join = StrokeJoin.Round))
        }
    }

    @Composable
    fun SearchGlass(color: Color, modifier: Modifier = Modifier, size: Dp = 18.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.10f
            drawCircle(color, radius = w * 0.26f, center = Offset(w * 0.43f, h * 0.43f), style = Stroke(sw))
            drawLine(color, Offset(w * 0.63f, h * 0.63f), Offset(w * 0.82f, h * 0.82f), sw, StrokeCap.Round)
        }
    }

    @Composable
    fun RefreshArc(color: Color, modifier: Modifier = Modifier, size: Dp = 20.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.095f
            val stroke = Stroke(sw, cap = StrokeCap.Round, join = StrokeJoin.Round)
            drawArc(
                color = color,
                startAngle = -35f,
                sweepAngle = 295f,
                useCenter = false,
                topLeft = Offset(w * 0.18f, h * 0.18f),
                size = Size(w * 0.64f, h * 0.64f),
                style = stroke
            )
            val arrow = Path().apply {
                moveTo(w * 0.62f, h * 0.12f)
                lineTo(w * 0.74f, h * 0.26f)
                lineTo(w * 0.56f, h * 0.30f)
            }
            drawPath(arrow, color = color, style = stroke)
        }
    }

    @Composable
    fun CloseX(color: Color, modifier: Modifier = Modifier, size: Dp = 16.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.12f
            drawLine(color, Offset(w * 0.24f, h * 0.24f), Offset(w * 0.76f, h * 0.76f), sw, StrokeCap.Round)
            drawLine(color, Offset(w * 0.76f, h * 0.24f), Offset(w * 0.24f, h * 0.76f), sw, StrokeCap.Round)
        }
    }

    @Composable
    fun CheckMark(color: Color, modifier: Modifier = Modifier, size: Dp = 16.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val p = Path().apply {
                moveTo(w * 0.18f, h * 0.54f)
                lineTo(w * 0.40f, h * 0.76f)
                lineTo(w * 0.82f, h * 0.28f)
            }
            drawPath(p, color = color, style = Stroke(w * 0.12f, cap = StrokeCap.Round, join = StrokeJoin.Round))
        }
    }
}
