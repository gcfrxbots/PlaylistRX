package com.playlistrx.app.ui.theme

import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Shapes
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.ui.unit.dp

private val RxDarkColorScheme = darkColorScheme(
    primary = RxRed,
    onPrimary = RxCream,
    primaryContainer = RxRedWash,
    onPrimaryContainer = RxRedBright,
    secondary = RxAmber,
    onSecondary = RxCanvas,
    secondaryContainer = WeightModerateWash,
    onSecondaryContainer = RxAmber,
    background = RxCanvas,
    onBackground = RxCream,
    surface = RxSurface,
    onSurface = RxCream,
    surfaceVariant = RxSurfaceElevated,
    onSurfaceVariant = RxTextSecondary,
    outline = RxBorder,
    outlineVariant = RxBorderStrong,
    error = RxRedBright,
    onError = RxCream,
    errorContainer = RxRedWash,
    onErrorContainer = RxRedBright
)

private val RxShapes = Shapes(
    small = RoundedCornerShape(10.dp),
    medium = RoundedCornerShape(14.dp),
    large = RoundedCornerShape(20.dp),
    extraLarge = RoundedCornerShape(24.dp)
)

@Composable
fun PlaylistRxTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = RxDarkColorScheme,
        typography = RxTypography,
        shapes = RxShapes,
        content = content
    )
}
