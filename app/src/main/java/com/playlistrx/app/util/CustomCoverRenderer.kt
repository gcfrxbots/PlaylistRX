package com.playlistrx.app.util

import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.graphics.Canvas
import android.graphics.Paint
import android.graphics.Path
import android.graphics.RectF
import android.graphics.Typeface
import java.io.ByteArrayOutputStream
import kotlin.math.abs

/**
 * Stamps a custom playlist's actual Spotify name onto the bottom prescription-paper area
 * of a base cover JPEG right before uploading to Spotify.
 * The pre-baked base images remain untouched for cover-art selection in the app UI.
 */
object CustomCoverRenderer {
    private const val CANVAS_COLOR = 0xFFF6F0E4.toInt()
    private const val PAPER_RULE_COLOR = 0xFFE2D9C8.toInt()
    private const val MARGIN_RED_COLOR = 0xFFDEA8AA.toInt()
    private const val INK_COLOR = 0xFF1D1A18.toInt()
    private const val MUTED_COLOR = 0xFF5E564E.toInt()

    private const val CARD_LEFT = 26f
    private const val CARD_TOP = 26f
    private const val CARD_RIGHT = 486f
    private const val CARD_BOTTOM = 486f
    private const val CARD_CORNER_RADIUS = 17f

    private const val PATCH_TOP = 382f
    private const val PATCH_BOTTOM = 480f
    private const val CENTER_X = 256f
    private const val MAX_TEXT_WIDTH = 396f
    private const val MAX_JPEG_BYTES = 180_000

    /**
     * Strips any leading `[RX]` prefix (case-insensitive), trims, and uppercases.
     * Falls back to `"CUSTOM MIX"` when blank.
     */
    fun formatCoverTitle(playlistName: String): String {
        val stripped = playlistName
            .trim()
            .replace(Regex("^\\[RX]\\s*", RegexOption.IGNORE_CASE), "")
            .trim()
        return if (stripped.isEmpty()) "CUSTOM MIX" else stripped.uppercase()
    }

    /**
     * Splits a long title near its midpoint at a word boundary (or hard-splits if a single
     * word exceeds [maxCharsPerLine]) and truncates the second line with `"..."` if needed.
     */
    fun splitIntoTwoLines(text: String, maxCharsPerLine: Int = 18): Pair<String, String> {
        val clean = text.trim().replace(Regex("\\s+"), " ")
        if (clean.length <= maxCharsPerLine) return clean to ""

        val words = clean.split(" ")
        if (words.size >= 2) {
            val mid = clean.length / 2
            var bestIdx = 1
            var bestDiff = Int.MAX_VALUE
            var running = 0
            for (i in 0 until words.size - 1) {
                running += words[i].length + (if (i > 0) 1 else 0)
                val diff = abs(running - mid)
                if (diff < bestDiff) {
                    bestDiff = diff
                    bestIdx = i + 1
                }
            }
            val line1 = words.subList(0, bestIdx).joinToString(" ").let {
                if (it.length > maxCharsPerLine) it.take(maxCharsPerLine) else it
            }
            val line2Raw = words.subList(bestIdx, words.size).joinToString(" ")
            val line2 = if (line2Raw.length > maxCharsPerLine) {
                line2Raw.take((maxCharsPerLine - 3).coerceAtLeast(1)).trimEnd() + "..."
            } else {
                line2Raw
            }
            return line1 to line2
        }

        val line1 = clean.take(maxCharsPerLine)
        val remainder = clean.substring(maxCharsPerLine)
        val line2 = if (remainder.length > maxCharsPerLine) {
            remainder.take((maxCharsPerLine - 3).coerceAtLeast(1)) + "..."
        } else {
            remainder
        }
        return line1 to line2
    }

    fun renderWithPlaylistName(baseJpegBytes: ByteArray, playlistName: String): ByteArray {
        val decoded = BitmapFactory.decodeByteArray(baseJpegBytes, 0, baseJpegBytes.size)
            ?: return baseJpegBytes
        val bitmap = if (decoded.isMutable && decoded.config == Bitmap.Config.ARGB_8888) {
            decoded
        } else {
            decoded.copy(Bitmap.Config.ARGB_8888, true).also {
                if (it !== decoded) decoded.recycle()
            }
        }

        return try {
            val canvas = Canvas(bitmap)
            val cardRect = RectF(CARD_LEFT, CARD_TOP, CARD_RIGHT, CARD_BOTTOM)
            val clipPath = Path().apply {
                addRoundRect(cardRect, CARD_CORNER_RADIUS, CARD_CORNER_RADIUS, Path.Direction.CW)
            }

            canvas.save()
            canvas.clipPath(clipPath)

            // Clear pre-baked bottom text area with parchment canvas color
            val fillPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
                color = CANVAS_COLOR
                style = Paint.Style.FILL
            }
            canvas.drawRect(CARD_LEFT, PATCH_TOP, CARD_RIGHT, PATCH_BOTTOM, fillPaint)

            // Redraw horizontal prescription ruled lines matching cover generator spacing
            val rulePaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
                color = PAPER_RULE_COLOR
                strokeWidth = 1.3f
                style = Paint.Style.STROKE
            }
            canvas.drawLine(CARD_LEFT, 394f, CARD_RIGHT, 394f, rulePaint)
            canvas.drawLine(CARD_LEFT, 430f, CARD_RIGHT, 430f, rulePaint)
            canvas.drawLine(CARD_LEFT, 466f, CARD_RIGHT, 466f, rulePaint)

            // Redraw left vertical red margin rule
            val marginPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
                color = MARGIN_RED_COLOR
                strokeWidth = 1.6f
                style = Paint.Style.STROKE
            }
            canvas.drawLine(62f, PATCH_TOP, 62f, PATCH_BOTTOM, marginPaint)

            val title = formatCoverTitle(playlistName)
            val titlePaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
                color = INK_COLOR
                typeface = Typeface.create(Typeface.MONOSPACE, Typeface.BOLD)
                textAlign = Paint.Align.CENTER
            }

            var fittedSingleSize: Float? = null
            var trySize = 38f
            while (trySize >= 26f) {
                titlePaint.textSize = trySize
                if (titlePaint.measureText(title) <= MAX_TEXT_WIDTH) {
                    fittedSingleSize = trySize
                    break
                }
                trySize -= 2f
            }

            if (fittedSingleSize != null) {
                titlePaint.textSize = fittedSingleSize
                canvas.drawText(title, CENTER_X, 434f, titlePaint)

                val subPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
                    color = MUTED_COLOR
                    typeface = Typeface.create(Typeface.MONOSPACE, Typeface.NORMAL)
                    textAlign = Paint.Align.CENTER
                    textSize = 18f
                }
                canvas.drawText("PLAYLISTRX CUSTOM MIX", CENTER_X, 463f, subPaint)
            } else {
                val (line1, line2) = splitIntoTwoLines(title)
                var twoLineSize = 30f
                while (twoLineSize >= 20f) {
                    titlePaint.textSize = twoLineSize
                    if (titlePaint.measureText(line1) <= MAX_TEXT_WIDTH &&
                        titlePaint.measureText(line2) <= MAX_TEXT_WIDTH
                    ) {
                        break
                    }
                    twoLineSize -= 2f
                }
                titlePaint.textSize = twoLineSize.coerceAtLeast(20f)
                canvas.drawText(line1, CENTER_X, 424f, titlePaint)
                if (line2.isNotEmpty()) {
                    canvas.drawText(line2, CENTER_X, 456f, titlePaint)
                }
            }

            canvas.restore()

            val out = ByteArrayOutputStream()
            bitmap.compress(Bitmap.CompressFormat.JPEG, 88, out)
            var result = out.toByteArray()
            if (result.size > MAX_JPEG_BYTES) {
                val smaller = ByteArrayOutputStream()
                bitmap.compress(Bitmap.CompressFormat.JPEG, 80, smaller)
                result = smaller.toByteArray()
            }
            result
        } finally {
            bitmap.recycle()
        }
    }
}
