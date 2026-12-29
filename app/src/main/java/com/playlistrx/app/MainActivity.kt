package com.playlistrx.app

import android.Manifest
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.activity.viewModels
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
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
            snackbarHost = { SnackbarHost(snackbarHostState) }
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
    var selectedPlaylistRole by remember { mutableStateOf(ManagedPlaylistRole.MASTER) }
    var settingsSubTab by remember { mutableIntStateOf(0) } // 0=Global, 1=History & Logs, 2=App & Account
    val activityContext = LocalContext.current

    Scaffold(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas)
            .statusBarsPadding(),
        containerColor = RxCanvas,
        snackbarHost = { SnackbarHost(snackbarHostState) },
        bottomBar = {
            NotebookBottomTabs(
                currentTab = currentTab,
                onSelect = { currentTab = it }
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
                            selectedPlaylistRole = role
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
                        onSelectRole = { selectedPlaylistRole = it },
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
                        onLogout = viewModel::logout
                    )
                }
            }
        }
    }
}

/**
 * Physical notebook divider tabs anchored at the bottom of the parchment pad.
 * Exactly 3 tabs: Home, Playlists, Settings.
 */
@Composable
private fun NotebookBottomTabs(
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
                .padding(horizontal = 8.dp),
            horizontalArrangement = Arrangement.spacedBy(6.dp),
            verticalAlignment = Alignment.Top
        ) {
            NotebookTabItem(
                label = MainTab.HOME.label,
                selected = currentTab == MainTab.HOME,
                modifier = Modifier.weight(1f),
                onClick = { onSelect(MainTab.HOME) }
            ) { color -> RxIcons.NotebookHome(color = color, size = 20.dp) }

            NotebookTabItem(
                label = MainTab.PLAYLISTS.label,
                selected = currentTab == MainTab.PLAYLISTS,
                modifier = Modifier.weight(1f),
                onClick = { onSelect(MainTab.PLAYLISTS) }
            ) { color -> RxIcons.PlaylistStack(color = color, size = 20.dp) }

            NotebookTabItem(
                label = MainTab.SETTINGS.label,
                selected = currentTab == MainTab.SETTINGS,
                modifier = Modifier.weight(1f),
                onClick = { onSelect(MainTab.SETTINGS) }
            ) { color -> RxIcons.MixerSliders(color = color, size = 20.dp) }
        }
        Spacer(Modifier.height(6.dp))
    }
}

@Composable
private fun NotebookTabItem(
    label: String,
    selected: Boolean,
    modifier: Modifier = Modifier,
    onClick: () -> Unit,
    icon: @Composable (Color) -> Unit
) {
    val tabBg = if (selected) RxCanvas else RxSurfaceElevated
    val iconColor = if (selected) RxRedBright else RxTextMuted
    val textColor = if (selected) RxInk else RxTextSecondary
    val tabHeight = if (selected) 60.dp else 52.dp

    Box(
        modifier = modifier
            .height(tabHeight)
            .clip(RoundedCornerShape(bottomStart = 12.dp, bottomEnd = 12.dp))
            .clickable { onClick() }
    ) {
        Canvas(modifier = Modifier.fillMaxSize()) {
            val w = size.width
            val h = size.height
            val r = 12.dp.toPx()
            val strokePx = 1.dp.toPx()

            val fillPath = Path().apply {
                moveTo(0f, 0f)
                lineTo(w, 0f)
                lineTo(w, h - r)
                quadraticTo(w, h, w - r, h)
                lineTo(r, h)
                quadraticTo(0f, h, 0f, h - r)
                close()
            }
            drawPath(fillPath, color = tabBg)

            val borderPath = Path().apply {
                moveTo(strokePx / 2f, 0f)
                lineTo(strokePx / 2f, h - r)
                quadraticTo(strokePx / 2f, h - strokePx / 2f, r, h - strokePx / 2f)
                lineTo(w - r, h - strokePx / 2f)
                quadraticTo(w - strokePx / 2f, h - strokePx / 2f, w - strokePx / 2f, h - r)
                lineTo(w - strokePx / 2f, 0f)
            }
            drawPath(borderPath, color = RxBorder, style = Stroke(width = strokePx))

            if (!selected) {
                drawLine(
                    color = RxBorder,
                    start = Offset(0f, strokePx / 2f),
                    end = Offset(w, strokePx / 2f),
                    strokeWidth = strokePx
                )
            } else {
                drawRoundRect(
                    color = RxRed,
                    topLeft = Offset(w * 0.28f, h - 5.dp.toPx()),
                    size = Size(w * 0.44f, 3.dp.toPx()),
                    cornerRadius = CornerRadius(2.dp.toPx(), 2.dp.toPx())
                )
            }
        }

        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(top = 6.dp, bottom = if (selected) 8.dp else 4.dp),
            horizontalAlignment = Alignment.CenterHorizontally,
            verticalArrangement = Arrangement.Center
        ) {
            icon(iconColor)
            Spacer(Modifier.height(2.dp))
            Text(
                text = label,
                fontFamily = RxMonoFont,
                fontSize = 11.sp,
                fontWeight = if (selected) FontWeight.Bold else FontWeight.Medium,
                color = textColor,
                maxLines = 1
            )
        }
    }
}
