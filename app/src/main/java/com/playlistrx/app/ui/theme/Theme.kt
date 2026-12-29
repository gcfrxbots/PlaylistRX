package com.playlistrx.app.ui.theme

import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Shapes
import androidx.compose.material3.lightColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.ui.unit.dp

private val RxLightColorScheme = lightColorScheme(
    primary = RxRed,
    onPrimary = RxOnRed,
    primaryContainer = RxRedWash,
    onPrimaryContainer = RxRedBright,
    secondary = RxAmber,
    onSecondary = RxOnRed,
    secondaryContainer = WeightModerateWash,
    onSecondaryContainer = RxAmber,
    background = RxCanvas,
    onBackground = RxInk,
    surface = RxSurface,
    onSurface = RxInk,
    surfaceVariant = RxSurfaceElevated,
    onSurfaceVariant = RxTextSecondary,
    inverseSurface = RxSurface,
    inverseOnSurface = RxInk,
    inversePrimary = RxRedBright,
    surfaceContainerLowest = RxSurface,
    surfaceContainerLow = RxCanvas,
    surfaceContainer = RxSurface,
    surfaceContainerHigh = RxSurfaceElevated,
    surfaceContainerHighest = RxSurfaceElevated,
    outline = RxBorder,
    outlineVariant = RxBorderSubtle,
    error = RxRedBright,
    onError = RxOnRed,
    errorContainer = RxRedWash,
    onErrorContainer = RxRedBright
)

private val RxShapes = Shapes(
    small = RoundedCornerShape(8.dp),
    medium = RoundedCornerShape(10.dp),
    large = RoundedCornerShape(14.dp),
    extraLarge = RoundedCornerShape(18.dp)
)

@Composable
fun PlaylistRxTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = RxLightColorScheme,
        typography = RxTypography,
        shapes = RxShapes,
        content = content
    )
}
