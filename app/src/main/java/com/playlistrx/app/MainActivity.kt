package com.playlistrx.app

import android.Manifest
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.activity.viewModels
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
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
import androidx.compose.runtime.remember
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.content.ContextCompat
import androidx.navigation.NavType
import androidx.navigation.compose.NavHost
import androidx.navigation.compose.composable
import androidx.navigation.compose.currentBackStackEntryAsState
import androidx.navigation.compose.rememberNavController
import androidx.navigation.navArgument
import com.playlistrx.app.domain.ManagedPlaylistRole
import com.playlistrx.app.ui.MainViewModel
import com.playlistrx.app.ui.auth.AuthScreen
import com.playlistrx.app.ui.home.HomeScreen
import com.playlistrx.app.ui.playlist.PlaylistDetailScreen
import com.playlistrx.app.ui.schedule.ScheduleScreen
import com.playlistrx.app.ui.settings.SettingsScreen
import com.playlistrx.app.ui.theme.PharmacyIcons
import com.playlistrx.app.ui.theme.PlaylistRxTheme
import com.playlistrx.app.ui.theme.RxBorder
import com.playlistrx.app.ui.theme.RxCanvas
import com.playlistrx.app.ui.theme.RxCream
import com.playlistrx.app.ui.theme.RxRedBright
import com.playlistrx.app.ui.theme.RxSurface
import com.playlistrx.app.ui.theme.RxTextMuted
import com.playlistrx.app.ui.weighting.WeightingScreen

class MainActivity : ComponentActivity() {

    private val viewModel: MainViewModel by viewModels()

    private val notificationPermissionLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { /* best effort */ }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        maybeRequestNotificationsPermission()
        handleOAuthIntent(intent)

        setContent {
            PlaylistRxTheme {
                PlaylistRxRoot(viewModel)
            }
        }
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

private object Routes {
    const val HOME = "home"
    const val DOSAGE = "dosage"
    const val REFILLS = "refills"
    const val SETTINGS = "settings"
    const val PLAYLIST_DETAIL = "playlist/{role}"
    fun playlistDetail(role: ManagedPlaylistRole) = "playlist/${role.name}"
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
        viewModel.checkForUpdatesSilentlyOnLaunch()
    }
    LaunchedEffect(bannerMessage) {
        bannerMessage?.let {
            snackbarHostState.showSnackbar(it)
            viewModel.clearBanner()
        }
    }

    if (!isAuthenticated) {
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
                    updateSettings = settings.updates,
                    onUpdateSettings = viewModel::updateSettings,
                    onCheckUpdates = viewModel::checkForUpdatesNow,
                    onDownloadUpdate = viewModel::downloadAndInstallUpdate,
                    onInstallReadyApk = viewModel::installReadyApk,
                    onImportJson = viewModel::importConfigJson,
                    onConnectClick = viewModel::startSpotifyLogin,
                    onDismissError = viewModel::clearAuthError
                )
            }
        }
        return
    }

    val navController = rememberNavController()
    val backStack by navController.currentBackStackEntryAsState()
    val currentRoute = backStack?.destination?.route
    val showBottomBar = currentRoute in setOf(Routes.HOME, Routes.DOSAGE, Routes.REFILLS, Routes.SETTINGS)

    Scaffold(
        modifier = Modifier
            .fillMaxSize()
            .background(RxCanvas)
            .statusBarsPadding(),
        containerColor = RxCanvas,
        snackbarHost = { SnackbarHost(snackbarHostState) },
        bottomBar = {
            if (showBottomBar) {
                RxBottomBar(
                    currentRoute = currentRoute ?: Routes.HOME,
                    onNavigate = { route ->
                        navController.navigate(route) {
                            popUpTo(Routes.HOME) { saveState = true }
                            launchSingleTop = true
                            restoreState = true
                        }
                    }
                )
            }
        }
    ) { padding ->
        NavHost(
            navController = navController,
            startDestination = Routes.HOME,
            modifier = Modifier.padding(padding)
        ) {
            composable(Routes.HOME) {
                HomeScreen(
                    settings = settings,
                    cache = cache,
                    processing = processing,
                    isSyncing = isSyncing,
                    updateState = updateState,
                    onDispenseNow = viewModel::runPrescriptionNow,
                    onSyncNow = viewModel::syncCurrentPlaylists,
                    onOpenPlaylist = { role -> navController.navigate(Routes.playlistDetail(role)) },
                    onOpenUpdates = {
                        navController.navigate(Routes.SETTINGS) {
                            popUpTo(Routes.HOME) { saveState = true }
                            launchSingleTop = true
                            restoreState = true
                        }
                    }
                )
            }
            composable(
                route = Routes.PLAYLIST_DETAIL,
                arguments = listOf(navArgument("role") { type = NavType.StringType })
            ) { entry ->
                val roleName = entry.arguments?.getString("role") ?: ManagedPlaylistRole.MASTER.name
                val role = runCatching { ManagedPlaylistRole.valueOf(roleName) }
                    .getOrDefault(ManagedPlaylistRole.MASTER)
                PlaylistDetailScreen(
                    role = role,
                    settings = settings,
                    snapshot = cache.snapshotFor(role),
                    availablePlaylists = availablePlaylists,
                    loadingPlaylists = loadingPlaylists,
                    onBack = { navController.popBackStack() },
                    onUpdateSettings = viewModel::updateSettings,
                    onLoadPlaylists = viewModel::loadUserPlaylistsForPicker,
                    onRunPrescription = viewModel::runPrescriptionNow
                )
            }
            composable(Routes.DOSAGE) {
                WeightingScreen(
                    settings = settings,
                    onUpdateSettings = viewModel::updateSettings
                )
            }
            composable(Routes.REFILLS) {
                ScheduleScreen(
                    settings = settings,
                    cache = cache,
                    processing = processing,
                    onUpdateSettings = viewModel::updateSettings,
                    onRunNow = viewModel::runPrescriptionNow
                )
            }
            composable(Routes.SETTINGS) {
                SettingsScreen(
                    settings = settings,
                    cache = cache,
                    updateState = updateState,
                    availablePlaylists = availablePlaylists,
                    loadingPlaylists = loadingPlaylists,
                    onUpdateSettings = viewModel::updateSettings,
                    onLoadPlaylists = viewModel::loadUserPlaylistsForPicker,
                    onReapplyCovers = viewModel::reapplyPlaylistCoversNow,
                    onCheckUpdates = viewModel::checkForUpdatesNow,
                    onDownloadUpdate = viewModel::downloadAndInstallUpdate,
                    onInstallReadyApk = viewModel::installReadyApk,
                    onExportJson = viewModel::exportConfigJson,
                    onImportJson = viewModel::importConfigJson,
                    onLogout = viewModel::logout
                )
            }
        }
    }
}

@Composable
private fun RxBottomBar(
    currentRoute: String,
    onNavigate: (String) -> Unit
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .background(RxSurface)
            .border(1.dp, RxBorder, RoundedCornerShape(topStart = 0.dp, topEnd = 0.dp))
            .navigationBarsPadding()
            .padding(horizontal = 8.dp, vertical = 8.dp),
        horizontalArrangement = Arrangement.SpaceAround,
        verticalAlignment = Alignment.CenterVertically
    ) {
        NavTabItem("Rx Home", currentRoute == Routes.HOME, { onNavigate(Routes.HOME) }) { color ->
            PharmacyIcons.PillBottle(color = color, size = 22.dp)
        }
        NavTabItem("Dosage", currentRoute == Routes.DOSAGE, { onNavigate(Routes.DOSAGE) }) { color ->
            PharmacyIcons.CapsulePill(color = color, size = 22.dp, filledHalf = currentRoute == Routes.DOSAGE)
        }
        NavTabItem("Refills", currentRoute == Routes.REFILLS, { onNavigate(Routes.REFILLS) }) { color ->
            PharmacyIcons.RefillClock(color = color, size = 22.dp)
        }
        NavTabItem("Settings", currentRoute == Routes.SETTINGS, { onNavigate(Routes.SETTINGS) }) { color ->
            PharmacyIcons.ApothecaryDial(color = color, size = 22.dp)
        }
    }
}

@Composable
private fun NavTabItem(
    label: String,
    selected: Boolean,
    onClick: () -> Unit,
    icon: @Composable (color: androidx.compose.ui.graphics.Color) -> Unit
) {
    val color = if (selected) RxRedBright else RxTextMuted
    Column(
        modifier = Modifier
            .clickable { onClick() }
            .padding(horizontal = 12.dp, vertical = 4.dp),
        horizontalAlignment = Alignment.CenterHorizontally,
        verticalArrangement = Arrangement.spacedBy(3.dp)
    ) {
        icon(color)
        Text(
            text = label,
            fontSize = 11.sp,
            fontWeight = if (selected) FontWeight.Bold else FontWeight.Normal,
            color = if (selected) RxCream else RxTextMuted
        )
    }
}
