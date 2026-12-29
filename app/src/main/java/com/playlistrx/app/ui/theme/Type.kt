package com.playlistrx.app.ui.theme

import androidx.compose.material3.Typography
import androidx.compose.ui.text.TextStyle
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.sp

val RxDisplayFont = FontFamily.Serif
val RxBodyFont = FontFamily.SansSerif
val RxMonoFont = FontFamily.Monospace

val RxTypography = Typography(
    headlineLarge = TextStyle(
        fontFamily = RxDisplayFont,
        fontWeight = FontWeight.Bold,
        fontSize = 28.sp,
        lineHeight = 34.sp,
        letterSpacing = (-0.3).sp,
        color = RxCream
    ),
    headlineMedium = TextStyle(
        fontFamily = RxDisplayFont,
        fontWeight = FontWeight.Bold,
        fontSize = 22.sp,
        lineHeight = 28.sp,
        letterSpacing = (-0.2).sp,
        color = RxCream
    ),
    titleLarge = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.Bold,
        fontSize = 19.sp,
        lineHeight = 24.sp,
        color = RxCream
    ),
    titleMedium = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.SemiBold,
        fontSize = 16.sp,
        lineHeight = 22.sp,
        color = RxCream
    ),
    titleSmall = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.SemiBold,
        fontSize = 14.sp,
        lineHeight = 20.sp,
        color = RxCream
    ),
    bodyLarge = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.Normal,
        fontSize = 15.sp,
        lineHeight = 21.sp,
        color = RxCream
    ),
    bodyMedium = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.Normal,
        fontSize = 13.sp,
        lineHeight = 19.sp,
        color = RxTextSecondary
    ),
    bodySmall = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.Normal,
        fontSize = 12.sp,
        lineHeight = 16.sp,
        color = RxTextMuted
    ),
    labelLarge = TextStyle(
        fontFamily = RxBodyFont,
        fontWeight = FontWeight.SemiBold,
        fontSize = 14.sp,
        lineHeight = 18.sp,
        letterSpacing = 0.1.sp,
        color = RxCream
    ),
    labelMedium = TextStyle(
        fontFamily = RxMonoFont,
        fontWeight = FontWeight.Medium,
        fontSize = 11.sp,
        lineHeight = 14.sp,
        letterSpacing = 0.6.sp,
        fontFeatureSettings = "tnum",
        color = RxTextSecondary
    ),
    labelSmall = TextStyle(
        fontFamily = RxMonoFont,
        fontWeight = FontWeight.Medium,
        fontSize = 10.sp,
        lineHeight = 12.sp,
        letterSpacing = 0.8.sp,
        fontFeatureSettings = "tnum",
        color = RxTextMuted
    )
)
