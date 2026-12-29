package com.playlistrx.app.ui.theme

import androidx.compose.foundation.Canvas
import androidx.compose.foundation.layout.size
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.StrokeJoin
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.drawscope.rotate
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp

/**
 * Hand-inked pharmacy-inspired vector icons drawn with organic rounded strokes.
 * Intentionally avoids generic stock Material icons so the app feels handcrafted.
 */
object PharmacyIcons {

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

            // Optical centering matching adaptive launcher icon
            val ox = -w * 0.01f
            val oy = -h * 0.02f

            // 1. X cross-stroke (deepest oxblood red, bottom layer)
            drawLine(
                color = xStrokeColor,
                start = Offset(w * 0.78f + ox, h * 0.56f + oy),
                end = Offset(w * 0.52f + ox, h * 0.84f + oy),
                strokeWidth = stroke.width,
                cap = StrokeCap.Round
            )

            // 2. R diagonal leg (core Pharmacy Rx red, middle layer)
            drawLine(
                color = rLegColor,
                start = Offset(w * 0.43f + ox, h * 0.48f + oy),
                end = Offset(w * 0.78f + ox, h * 0.84f + oy),
                strokeWidth = stroke.width,
                cap = StrokeCap.Round
            )

            // 3. P stem + rounded bowl (slightly lighter Pharmacy red, top layer)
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
    fun PillBottle(color: Color, modifier: Modifier = Modifier, size: Dp = 24.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)

            // Cap
            drawRoundRect(
                color = color,
                topLeft = Offset(w * 0.24f, h * 0.12f),
                size = Size(w * 0.52f, h * 0.16f),
                cornerRadius = CornerRadius(w * 0.05f, w * 0.05f),
                style = stroke
            )
            // Bottle body
            drawRoundRect(
                color = color,
                topLeft = Offset(w * 0.21f, h * 0.28f),
                size = Size(w * 0.58f, h * 0.60f),
                cornerRadius = CornerRadius(w * 0.10f, w * 0.10f),
                style = stroke
            )
            // Little pharmacy cross on label
            val cx = w * 0.50f
            val cy = h * 0.59f
            drawLine(color, Offset(cx - w * 0.10f, cy), Offset(cx + w * 0.10f, cy), strokeWidth = sw, cap = StrokeCap.Round)
            drawLine(color, Offset(cx, cy - w * 0.10f), Offset(cx, cy + w * 0.10f), strokeWidth = sw, cap = StrokeCap.Round)
        }
    }

    @Composable
    fun CapsulePill(color: Color, modifier: Modifier = Modifier, size: Dp = 24.dp, filledHalf: Boolean = false) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)

            rotate(-38f) {
                val left = w * 0.16f
                val top = h * 0.34f
                val rectW = w * 0.68f
                val rectH = h * 0.32f
                val cr = CornerRadius(rectH / 2f, rectH / 2f)
                if (filledHalf) {
                    drawRoundRect(
                        color = color.copy(alpha = 0.25f),
                        topLeft = Offset(left, top),
                        size = Size(rectW * 0.5f, rectH),
                        cornerRadius = cr
                    )
                }
                drawRoundRect(
                    color = color,
                    topLeft = Offset(left, top),
                    size = Size(rectW, rectH),
                    cornerRadius = cr,
                    style = stroke
                )
                drawLine(
                    color = color,
                    start = Offset(w * 0.50f, top),
                    end = Offset(w * 0.50f, top + rectH),
                    strokeWidth = sw,
                    cap = StrokeCap.Round
                )
            }
        }
    }

    @Composable
    fun RefillClock(color: Color, modifier: Modifier = Modifier, size: Dp = 24.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            val stroke = Stroke(width = sw, cap = StrokeCap.Round, join = StrokeJoin.Round)

            // Slightly open circular arc (refill arrow feel)
            drawArc(
                color = color,
                startAngle = -55f,
                sweepAngle = 315f,
                useCenter = false,
                topLeft = Offset(w * 0.17f, h * 0.17f),
                size = Size(w * 0.66f, h * 0.66f),
                style = stroke
            )
            // Arrow head
            val arrow = Path().apply {
                moveTo(w * 0.62f, h * 0.11f)
                lineTo(w * 0.72f, h * 0.24f)
                lineTo(w * 0.56f, h * 0.26f)
            }
            drawPath(arrow, color = color, style = stroke)
            // Clock hands (pointing near 3:00!)
            drawLine(color, Offset(w * 0.50f, h * 0.50f), Offset(w * 0.50f, h * 0.31f), sw, StrokeCap.Round)
            drawLine(color, Offset(w * 0.50f, h * 0.50f), Offset(w * 0.66f, h * 0.50f), sw, StrokeCap.Round)
        }
    }

    @Composable
    fun ApothecaryDial(color: Color, modifier: Modifier = Modifier, size: Dp = 24.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.085f
            // 3 tactile slider lines like a pharmacy mixing board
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
    fun CrossBadge(color: Color, modifier: Modifier = Modifier, size: Dp = 18.dp) {
        Canvas(modifier = modifier.size(size)) {
            val w = this.size.width
            val h = this.size.height
            val sw = w * 0.22f
            drawLine(color, Offset(w * 0.50f, h * 0.18f), Offset(w * 0.50f, h * 0.82f), sw, StrokeCap.Round)
            drawLine(color, Offset(w * 0.18f, h * 0.50f), Offset(w * 0.82f, h * 0.50f), sw, StrokeCap.Round)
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
