package com.playlistrx.app

import android.Manifest
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.BackHandler
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.activity.viewModels
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Snackbar
import androidx.compose.material3.SnackbarHost
import androidx.compose.material3.SnackbarHostState
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.content.ContextCompat
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.ui.MainViewModel
import com.playlistrx.app.ui.auth.AuthScreen
import com.playlistrx.app.ui.components.InitialSetupWizardDialog
import com.playlistrx.app.ui.home.HomeScreen
import com.playlistrx.app.ui.playlist.PlaylistsScreen
import com.playlistrx.app.ui.settings.SettingsScreen
import com.playlistrx.app.ui.theme.PlaylistRxTheme
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxIcons
import com.playlistrx.app.ui.theme.RxInk
import com.playlistrx.app.ui.theme.RxMonoFont
import com.playlistrx.app.ui.theme.RxRed
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxSurfaceElevated
import com.playlistrx.app.ui.theme.RxTabStripBg
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.theme.RxTextSecondary

class MainActivity : ComponentActivity() {

    private val viewModel: MainViewModel by viewModels()

    private val notificationPermissionLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { /* best effort */ }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge(
            statusBarStyle = SystemBarStyle.light(0xFFF6F0E4.toInt(), 0xFFF6F0E4.toInt()),
            navigationBarStyle = SystemBarStyle.light(0xFFE6DDD0.toInt(), 0xFFE6DDD0.toInt())
        )
        maybeRequestNotificationsPermission()
        handleOAuthIntent(intent)

        setContent {
            PlaylistRxTheme {
                PlaylistRxRoot(viewModel)
            }
        }
    }

    override fun onResume() {
        super.onResume()
        viewModel.refreshUpdatePermissions()
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        handleOAuthIntent(intent)
    }

    private fun handleOAuthIntent(intent: Intent?) {
        val data = intent?.data ?: return
        if (data.scheme.equals("playlistrx", ignoreCase = true) &&
            data.host.equals("callback", ignoreCase = true)
        ) {
            viewModel.handleAuthRedirect(data)
            intent.data = null
        }
    }

    private fun maybeRequestNotificationsPermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            val granted = ContextCompat.checkSelfPermission(
                this,
                Manifest.permission.POST_NOTIFICATIONS
            ) == PackageManager.PERMISSION_GRANTED
            if (!granted) {
                notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }
    }
}

private enum class MainTab(val label: String) {
    HOME("Home"),
    PLAYLISTS("Playlists"),
    SETTINGS("Settings")
}

@Composable
private fun PlaylistRxRoot(viewModel: MainViewModel) {
    val isAuthenticated by viewModel.isAuthenticated.collectAsState()
    val settingsLoaded by viewModel.settingsLoaded.collectAsState()
    val settings by viewModel.settings.collectAsState()
    val cache by viewModel.cache.collectAsState()
    val processing by viewModel.processing.collectAsState()
    val updateState by viewModel.updateState.collectAsState()
    val authBusy by viewModel.authBusy.collectAsState()
    val authError by viewModel.authError.collectAsState()
    val bannerMessage by viewModel.bannerMessage.collectAsState()
    val isSyncing by viewModel.isSyncing.collectAsState()
    val availablePlaylists by viewModel.availablePlaylists.collectAsState()
    val loadingPlaylists by viewModel.loadingPlaylists.collectAsState()

    val snackbarHostState = remember { SnackbarHostState() }
    LaunchedEffect(Unit) {
        viewModel.checkForUpdatesIfStale()
    }
    LaunchedEffect(bannerMessage) {
        bannerMessage?.let {
            snackbarHostState.showSnackbar(it)
            viewModel.clearBanner()
        }
    }

    if (!isAuthenticated) {
        val activityContext = LocalContext.current
        Scaffold(
            modifier = Modifier
                .fillMaxSize()
                .background(RxCanvas)
                .statusBarsPadding()
                .navigationBarsPadding(),
            containerColor = RxCanvas,
            snackbarHost = { RxSnackbarHost(snackbarHostState) }
        ) { padding ->
            Box(
                modifier = Modifier
                    .fillMaxSize()
                    .padding(padding)
            ) {
                AuthScreen(
                    initialClientId = settings.spotifyClientId,
                    initialRedirectUri = settings.spotifyRedirectUri,
                    isBusy = authBusy,
                    errorMessage = authError,
                    updateState = updateState,
                    onSelectUpdateBranch = viewModel::selectUpdateBranch,
                    onCheckUpdates = viewModel::checkForUpdatesNow,
                    onToggleAutoCheck = viewModel::setAutoCheckUpdates,
                    onInstallUpdate = { viewModel.downloadAndInstallUpdate(activityContext) },
                    onOpenUnknownSourcesSettings = { viewModel.openUnknownSourcesSettings(activityContext) },
                    onImportJson = viewModel::importConfigJson,
                    onConnectClick = viewModel::startSpotifyLogin,
                    onDismissError = viewModel::clearAuthError
                )
            }
        }
        return
    }

    var currentTab by remember { mutableStateOf(MainTab.HOME) }
    var selectedPlaylistRole by remember { mutableStateOf<ManagedPlaylistRole?>(null) }
    var selectedCustomPlaylistId by remember { mutableStateOf<String?>(null) }
    var settingsSubTab by remember { mutableIntStateOf(0) } // 0=Global, 1=History & Logs, 2=App & Account
    var manualWizardOpen by remember { mutableStateOf(false) }
    val activityContext = LocalContext.current

    if (manualWizardOpen || (settingsLoaded && !settings.initialSetupCompleted)) {
        InitialSetupWizardDialog(
            settings = settings,
            availablePlaylists = availablePlaylists,
            loadingPlaylists = loadingPlaylists,
            onUpdateSettings = viewModel::updateSettings,
            onLoadPlaylists = viewModel::loadUserPlaylistsForPicker,
            onComplete = {
                manualWizardOpen = false
                viewModel.markInitialSetupCompleted()
            }
        )
    }

    BackHandler(enabled = currentTab == MainTab.PLAYLISTS && (selectedPlaylistRole != null || selectedCustomPlaylistId != null)) {
        selectedPlaylistRole = null
        selectedCustomPlaylistId = null
    }

    Scaffold(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas)
            .statusBarsPadding(),
        containerColor = RxCanvas,
        snackbarHost = { RxSnackbarHost(snackbarHostState) },
        bottomBar = {
            TornPaperBottomTabs(
                currentTab = currentTab,
                onSelect = { tab ->
                    if (tab == MainTab.PLAYLISTS) {
                        selectedPlaylistRole = null
                        selectedCustomPlaylistId = null
                    }
                    currentTab = tab
                }
            )
        }
    ) { padding ->
        Box(
            modifier = Modifier
                .fillMaxSize()
                .padding(padding)
        ) {
            when (currentTab) {
                MainTab.HOME -> {
                    HomeScreen(
                        settings = settings,
                        cache = cache,
                        processing = processing,
                        isSyncing = isSyncing,
                        updateState = updateState,
                        onRunNow = viewModel::runPrescriptionNow,
                        onSyncNow = viewModel::syncCurrentPlaylists,
                        onOpenPlaylist = { role ->
                            selectedCustomPlaylistId = null
                            selectedPlaylistRole = role
                            currentTab = MainTab.PLAYLISTS
                        },
                        onOpenCustomPlaylist = { customId ->
                            selectedPlaylistRole = null
                            selectedCustomPlaylistId = customId
                            currentTab = MainTab.PLAYLISTS
                        },
                        onOpenUpdates = {
                            settingsSubTab = 2
                            currentTab = MainTab.SETTINGS
                        }
                    )
                }
                MainTab.PLAYLISTS -> {
                    PlaylistsScreen(
                        selectedRole = selectedPlaylistRole,
                        onSelectRole = {
                            selectedCustomPlaylistId = null
                            selectedPlaylistRole = it
                        },
                        selectedCustomId = selectedCustomPlaylistId,
                        onSelectCustomId = {
                            selectedPlaylistRole = null
                            selectedCustomPlaylistId = it
                        },
                        settings = settings,
                        cache = cache,
                        availablePlaylists = availablePlaylists,
                        loadingPlaylists = loadingPlaylists,
                        onUpdateSettings = viewModel::updateSettings,
                        onLoadPlaylists = viewModel::loadUserPlaylistsForPicker,
                        onRunNow = viewModel::runPrescriptionNow
                    )
                }
                MainTab.SETTINGS -> {
                    SettingsScreen(
                        selectedSubTab = settingsSubTab,
                        onSelectSubTab = { settingsSubTab = it },
                        settings = settings,
                        cache = cache,
                        processing = processing,
                        updateState = updateState,
                        availablePlaylists = availablePlaylists,
                        loadingPlaylists = loadingPlaylists,
                        onUpdateSettings = viewModel::updateSettings,
                        onLoadPlaylists = viewModel::loadUserPlaylistsForPicker,
                        onRunNow = viewModel::runPrescriptionNow,
                        onReapplyCovers = viewModel::reapplyPlaylistCoversNow,
                        onSelectUpdateBranch = viewModel::selectUpdateBranch,
                        onCheckUpdates = viewModel::checkForUpdatesNow,
                        onToggleAutoCheck = viewModel::setAutoCheckUpdates,
                        onInstallUpdate = { viewModel.downloadAndInstallUpdate(activityContext) },
                        onOpenUnknownSourcesSettings = { viewModel.openUnknownSourcesSettings(activityContext) },
                        onExportJson = viewModel::exportConfigJson,
                        onImportJson = viewModel::importConfigJson,
                        onLaunchSetupWizard = { manualWizardOpen = true },
                        onLogout = viewModel::logout
                    )
                }
            }
        }
    }
}

@Composable
private fun RxSnackbarHost(hostState: SnackbarHostState) {
    SnackbarHost(hostState = hostState) { data ->
        Snackbar(
            snackbarData = data,
            containerColor = RxSurface,
            contentColor = RxInk,
            actionColor = RxRedBright,
            dismissActionContentColor = RxTextSecondary,
            shape = RoundedCornerShape(6.dp),
            modifier = Modifier
                .padding(horizontal = 12.dp, vertical = 6.dp)
                .border(1.dp, RxBorder, RoundedCornerShape(6.dp))
        )
    }
}

// Deterministic hand-torn bottom edge profiles (relative heights in 0..1 across width)
// Each tab gets its own unique organic ripped deckle edge so no two tabs look identical.
private val HOME_TEAR_PROFILE = arrayOf(
    0.00f to 0.72f, 0.08f to 0.88f, 0.16f to 0.78f, 0.25f to 0.94f,
    0.34f to 0.80f, 0.43f to 0.90f, 0.52f to 0.76f, 0.62f to 0.96f,
    0.72f to 0.81f, 0.81f to 0.92f, 0.91f to 0.77f, 1.00f to 0.86f
)

private val PLAYLISTS_TEAR_PROFILE = arrayOf(
    0.00f to 0.84f, 0.07f to 0.71f, 0.15f to 0.92f, 0.24f to 0.79f,
    0.33f to 0.95f, 0.42f to 0.74f, 0.51f to 0.89f, 0.60f to 0.82f,
    0.69f to 0.96f, 0.79f to 0.75f, 0.89f to 0.90f, 1.00f to 0.78f
)

private val SETTINGS_TEAR_PROFILE = arrayOf(
    0.00f to 0.76f, 0.09f to 0.91f, 0.18f to 0.73f, 0.28f to 0.87f,
    0.38f to 0.79f, 0.48f to 0.95f, 0.58f to 0.77f, 0.67f to 0.91f,
    0.76f to 0.83f, 0.85f to 0.96f, 0.93f to 0.75f, 1.00f to 0.85f
)

private val TornShadowKraft = Color(0xFFC8BCA6)
private val TornFiberHighlight = Color(0xFFFFFDF8)
private val InactiveManila = Color(0xFFE6DBC6)

/**
 * Hand-torn paper divider tabs anchored at the bottom of the prescription sheet.
 * Exactly 3 tabs: Home, Playlists, Settings.
 * Active tab seamlessly merges upward in parchment (#F6F0E4) with no top border;
 * inactive tabs sit in aged manila tucked under the crisp top edge.
 */
@Composable
private fun TornPaperBottomTabs(
    currentTab: MainTab,
    onSelect: (MainTab) -> Unit
) {
    Column(
        modifier = Modifier
            .fillMaxWidth()
            .background(RxTabStripBg)
            .navigationBarsPadding()
    ) {
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 6.dp),
            horizontalArrangement = Arrangement.spacedBy(5.dp),
            verticalAlignment = Alignment.Top
        ) {
            TornPaperTabItem(
                label = MainTab.HOME.label,
                selected = currentTab == MainTab.HOME,
                tearProfile = HOME_TEAR_PROFILE,
                modifier = Modifier.weight(1f),
                onClick = { onSelect(MainTab.HOME) }
            ) { color -> RxIcons.NotebookHome(color = color, size = 18.dp) }

            TornPaperTabItem(
                label = MainTab.PLAYLISTS.label,
                selected = currentTab == MainTab.PLAYLISTS,
                tearProfile = PLAYLISTS_TEAR_PROFILE,
                modifier = Modifier.weight(1f),
                onClick = { onSelect(MainTab.PLAYLISTS) }
            ) { color -> RxIcons.PlaylistStack(color = color, size = 18.dp) }

            TornPaperTabItem(
                label = MainTab.SETTINGS.label,
                selected = currentTab == MainTab.SETTINGS,
                tearProfile = SETTINGS_TEAR_PROFILE,
                modifier = Modifier.weight(1f),
                onClick = { onSelect(MainTab.SETTINGS) }
            ) { color -> RxIcons.MixerSliders(color = color, size = 18.dp) }
        }
        Spacer(Modifier.height(4.dp))
    }
}

@Composable
private fun TornPaperTabItem(
    label: String,
    selected: Boolean,
    tearProfile: Array<Pair<Float, Float>>,
    modifier: Modifier = Modifier,
    onClick: () -> Unit,
    icon: @Composable (Color) -> Unit
) {
    val tabBg = if (selected) RxCanvas else InactiveManila
    val iconColor = if (selected) RxRedBright else RxTextMuted
    val textColor = if (selected) RxInk else RxTextSecondary
    val tabHeight = if (selected) 74.dp else 66.dp

    Box(
        modifier = modifier
            .height(tabHeight)
            .clickable { onClick() }
    ) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val w = size.width
            val h = size.height
            val strokePx = 1.dp.toPx()
            val tearDrop = 2.5.dp.toPx()
            val minTearY = h - 13.dp.toPx()
            val tearRange = (h - tearDrop - 2.dp.toPx()) - minTearY

            fun tearY(norm: Float): Float {
                // Map profile values (0.71..0.96) cleanly into the bottom torn band
                val t = ((norm - 0.70f) / 0.28f).coerceIn(0f, 1f)
                return minTearY + t * tearRange
            }

            // Kraft drop shadow shifted down beneath the ripped edge
            val shadowPath = Path().apply {
                moveTo(strokePx, 2.dp.toPx())
                lineTo(w - strokePx, 2.dp.toPx())
                for (i in tearProfile.lastIndex downTo 0) {
                    val (xf, yf) = tearProfile[i]
                    lineTo(xf * w, tearY(yf) + tearDrop)
                }
                close()
            }
            drawPath(shadowPath, color = TornShadowKraft.copy(alpha = if (selected) 0.75f else 0.5f))

            // Main tab sheet with hand-torn bottom edge
            val fillPath = Path().apply {
                moveTo(strokePx / 2f, 0f)
                lineTo(w - strokePx / 2f, 0f)
                for (i in tearProfile.lastIndex downTo 0) {
                    val (xf, yf) = tearProfile[i]
                    val px = (xf * w).coerceIn(strokePx / 2f, w - strokePx / 2f)
                    lineTo(px, tearY(yf))
                }
                close()
            }
            drawPath(fillPath, color = tabBg)

            // Delicate white ripped paper-fiber highlight along bottom underside
            val fiberPath = Path().apply {
                val (x0, y0) = tearProfile[0]
                moveTo((x0 * w).coerceIn(strokePx, w - strokePx), tearY(y0) - 1.dp.toPx())
                for (i in 1..tearProfile.lastIndex) {
                    val (xf, yf) = tearProfile[i]
                    lineTo((xf * w).coerceIn(strokePx, w - strokePx), tearY(yf) - 1.dp.toPx())
                }
            }
            drawPath(
                fiberPath,
                color = TornFiberHighlight.copy(alpha = if (selected) 0.9f else 0.65f),
                style = Stroke(width = 1.6.dp.toPx())
            )

            // Crisp ink outline tracing left edge, jagged tear bottom, and right edge
            val borderPath = Path().apply {
                moveTo(strokePx / 2f, 0f)
                for (i in tearProfile.indices) {
                    val (xf, yf) = tearProfile[i]
                    val px = (xf * w).coerceIn(strokePx / 2f, w - strokePx / 2f)
                    lineTo(px, tearY(yf))
                }
                lineTo(w - strokePx / 2f, 0f)
            }
            drawPath(
                borderPath,
                color = if (selected) RxBorder else RxBorder.copy(alpha = 0.72f),
                style = Stroke(width = strokePx)
            )

            if (!selected) {
                // Top horizontal rule so inactive tabs tuck underneath the active sheet
                drawLine(
                    color = RxBorder,
                    start = Offset(0f, strokePx / 2f),
                    end = Offset(w, strokePx / 2f),
                    strokeWidth = strokePx
                )
            } else {
                // Subtle red pen underline tick inside the selected torn tab
                drawRoundRect(
                    color = RxRed,
                    topLeft = Offset(w * 0.28f, minTearY - 4.dp.toPx()),
                    size = Size(w * 0.44f, 2.5.dp.toPx()),
                    cornerRadius = CornerRadius(1.5.dp.toPx(), 1.5.dp.toPx())
                )
            }
        }

        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(top = 6.dp, bottom = if (selected) 20.dp else 15.dp),
            horizontalAlignment = Alignment.CenterHorizontally,
            verticalArrangement = Arrangement.Center
        ) {
            icon(iconColor)
            Spacer(Modifier.height(2.dp))
            Text(
                text = label,
                fontFamily = RxMonoFont,
                fontSize = 11.sp,
                lineHeight = 14.sp,
                fontWeight = if (selected) FontWeight.Bold else FontWeight.Medium,
                color = textColor,
                softWrap = false,
                maxLines = 1
            )
        }
    }
}
