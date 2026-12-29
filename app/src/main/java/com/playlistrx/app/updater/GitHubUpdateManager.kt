package com.playlistrx.app.updater

import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.MediaStore
import android.provider.Settings
import android.util.Log
import androidx.core.content.FileProvider
import androidx.core.content.pm.PackageInfoCompat
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import java.io.File

data class DownloadProgressState(
    val label: String,
    val downloadedBytes: Long,
    val totalBytes: Long
)

data class UpdateUiState(
    val installedVersionCode: Long,
    val installedVersionName: String,
    val branch: String,
    val autoCheckEnabled: Boolean,
    val checking: Boolean = false,
    val lastCheckedMs: Long? = null,
    val lastError: String? = null,
    val statusMessage: String? = null,
    val manifest: ReleaseManifest? = null,
    val downloadProgress: DownloadProgressState? = null,
    val updateAvailable: Boolean = false,
    val isDowngrade: Boolean = false,
    val needsUnknownSourcesPermission: Boolean = false
)

/**
 * Port of rxdev-core's UpdateManager tailored for PlaylistRX.
 * Always pulls from gcfrxbots/PlaylistRX with simple Main / Dev channel buttons,
 * cache-busted manifest fetches, strict SHA-256 verification, in-place APK upgrades,
 * and automatic Save-to-Downloads + Uninstall flow for downgrades.
 */
class GitHubUpdateManager(
    context: Context,
    private val client: UpdateRepositoryClient = UpdateRepositoryClient()
) {
    private val appContext = context.applicationContext
    private val prefs = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    private val json = Json { ignoreUnknownKeys = true }
    private val checkMutex = Mutex()
    private val downloadMutex = Mutex()

    private val _uiState: MutableStateFlow<UpdateUiState>
    val uiState: StateFlow<UpdateUiState>
        get() = _uiState.asStateFlow()

    init {
        val (code, name) = readInstalledVersion()
        val savedBranch = prefs.getString(KEY_BRANCH, UpdateRepositoryClient.DEFAULT_BRANCH)
        val branch = if (savedBranch.equals("dev", ignoreCase = true)) "dev" else "main"
        val autoCheck = prefs.getBoolean(KEY_AUTO_CHECK, true)
        val lastChecked = prefs.getLong(KEY_LAST_CHECKED_MS, 0L).takeIf { it > 0L }
        val cachedManifest = loadCachedManifest()

        _uiState = MutableStateFlow(
            recomputeFlags(
                UpdateUiState(
                    installedVersionCode = code,
                    installedVersionName = name,
                    branch = branch,
                    autoCheckEnabled = autoCheck,
                    lastCheckedMs = lastChecked,
                    manifest = cachedManifest,
                    needsUnknownSourcesPermission = !canInstallPackages()
                )
            )
        )
    }

    fun refreshPermissionState() {
        _uiState.update { it.copy(needsUnknownSourcesPermission = !canInstallPackages()) }
    }

    fun canInstallPackages(): Boolean {
        return Build.VERSION.SDK_INT < Build.VERSION_CODES.O ||
            appContext.packageManager.canRequestPackageInstalls()
    }

    fun openUnknownSourcesSettings(context: Context = appContext) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) return
        val intent = Intent(
            Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
            Uri.parse("package:${appContext.packageName}")
        ).apply {
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        context.startActivity(intent)
    }

    fun setAutoCheckEnabled(enabled: Boolean) {
        prefs.edit().putBoolean(KEY_AUTO_CHECK, enabled).apply()
        _uiState.update { it.copy(autoCheckEnabled = enabled) }
        if (enabled) {
            UpdateScheduler.schedule(appContext)
        } else {
            UpdateScheduler.cancel(appContext)
        }
    }

    suspend fun setBranch(branch: String): Result<ReleaseManifest> {
        val normalized = if (branch.trim().equals("dev", ignoreCase = true)) "dev" else "main"
        prefs.edit().putString(KEY_BRANCH, normalized).apply()
        _uiState.update {
            recomputeFlags(
                it.copy(
                    branch = normalized,
                    manifest = null,
                    lastError = null,
                    statusMessage = "Switched channel to ${if (normalized == "dev") "Dev" else "Main"}"
                )
            )
        }
        return checkForUpdates(silent = false)
    }

    suspend fun checkIfStale(minIntervalMs: Long = DEFAULT_STALE_INTERVAL_MS) {
        val current = _uiState.value
        if (!current.autoCheckEnabled) return
        val elapsed = System.currentTimeMillis() - (current.lastCheckedMs ?: 0L)
        if (current.lastCheckedMs == null || elapsed >= minIntervalMs) {
            checkForUpdates(silent = true)
        }
    }

    suspend fun checkForUpdates(silent: Boolean = false): Result<ReleaseManifest> = checkMutex.withLock {
        _uiState.update {
            it.copy(
                checking = true,
                lastError = if (silent) it.lastError else null,
                statusMessage = if (silent) it.statusMessage else null
            )
        }

        val current = _uiState.value
        val url = UpdateRepositoryClient.manifestUrl(current.branch)
        val result = client.fetchManifest(url)

        result.onSuccess { manifest ->
            val now = System.currentTimeMillis()
            saveCachedManifest(manifest)
            prefs.edit().putLong(KEY_LAST_CHECKED_MS, now).apply()

            _uiState.update { state ->
                val updated = recomputeFlags(
                    state.copy(
                        checking = false,
                        lastCheckedMs = now,
                        lastError = null,
                        manifest = manifest,
                        needsUnknownSourcesPermission = !canInstallPackages()
                    )
                )
                if (!silent) {
                    val note = when {
                        updated.isDowngrade -> "Older build available on ${updated.branch}"
                        updated.updateAvailable -> "Update available: v${manifest.app?.versionName}"
                        manifest.app == null -> "No APK release listed in Releases/manifest.json"
                        else -> "Up to date (v${updated.installedVersionName})"
                    }
                    updated.copy(statusMessage = note)
                } else {
                    updated
                }
            }
        }.onFailure { err ->
            Log.w(TAG, "Update check failed for $url", err)
            val friendly = if (!silent) {
                if (err.message?.contains("404") == true) {
                    "No Releases/manifest.json found on ${UpdateRepositoryClient.REPO} (${current.branch}) yet."
                } else {
                    err.message ?: "Failed to check GitHub updates"
                }
            } else {
                _uiState.value.lastError
            }
            _uiState.update { it.copy(checking = false, lastError = friendly) }
        }

        return result
    }

    suspend fun downloadAndInstallUpdate(activityContext: Context): Result<Unit> = downloadMutex.withLock {
        val stateSnapshot = _uiState.value
        val manifest = stateSnapshot.manifest
            ?: return Result.failure(IllegalStateException("Check for updates first"))

        if (!canInstallPackages()) {
            _uiState.update {
                it.copy(
                    needsUnknownSourcesPermission = true,
                    statusMessage = "Allow 'Install unknown apps' for PlaylistRX, then tap Install again."
                )
            }
            openUnknownSourcesSettings(activityContext)
            return Result.failure(SecurityException("Install unknown apps permission required"))
        }

        val remote = manifest.app
            ?: return Result.failure(IllegalStateException("No PlaylistRX release found in manifest"))

        val isDowngrade = UpdateVersionComparator.isDowngrade(
            installedVersionCode = stateSnapshot.installedVersionCode,
            installedVersionName = stateSnapshot.installedVersionName,
            remote = remote
        )
        val effectiveUrl = UpdateRepositoryClient.resolveBranchUrl(remote.downloadUrl, stateSnapshot.branch)
        val sanitizedName = sanitizeFilename(remote.file, "PlaylistRX.apk")
        val destFile = File(File(appContext.cacheDir, UPDATES_DIR_NAME), sanitizedName)

        _uiState.update {
            it.copy(
                lastError = null,
                statusMessage = "Downloading PlaylistRX v${remote.versionName}…",
                downloadProgress = DownloadProgressState(
                    label = "PlaylistRX v${remote.versionName}",
                    downloadedBytes = 0L,
                    totalBytes = remote.sizeBytes
                )
            )
        }

        val dlResult = client.downloadVerifiedFile(
            downloadUrl = effectiveUrl,
            expectedSha256 = remote.sha256,
            destinationFile = destFile,
            expectedSizeBytes = remote.sizeBytes,
            onProgress = { dl, total ->
                _uiState.update { st ->
                    st.copy(
                        downloadProgress = st.downloadProgress?.copy(
                            downloadedBytes = dl,
                            totalBytes = total
                        )
                    )
                }
            }
        )

        dlResult.onFailure { err ->
            Log.e(TAG, "APK download failed", err)
            _uiState.update {
                it.copy(
                    downloadProgress = null,
                    lastError = err.message ?: "Download failed",
                    statusMessage = null
                )
            }
            return Result.failure(err)
        }

        if (isDowngrade) {
            return handleApkDowngrade(activityContext, destFile, remote.versionName)
        }

        return try {
            withContext(Dispatchers.Main) {
                val uri = FileProvider.getUriForFile(
                    appContext,
                    "${appContext.packageName}.fileprovider",
                    destFile
                )
                val installIntent = Intent(Intent.ACTION_VIEW).apply {
                    setDataAndType(uri, APK_MIME_TYPE)
                    addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                }
                activityContext.startActivity(installIntent)
            }
            _uiState.update {
                it.copy(
                    downloadProgress = null,
                    needsUnknownSourcesPermission = false,
                    statusMessage = "Installer opened for PlaylistRX v${remote.versionName}."
                )
            }
            Result.success(Unit)
        } catch (t: Throwable) {
            Log.e(TAG, "Unable to open APK installer", t)
            _uiState.update {
                it.copy(
                    downloadProgress = null,
                    lastError = "Unable to launch Android installer: ${t.message}"
                )
            }
            Result.failure(t)
        }
    }

    fun clearStatusMessage() {
        _uiState.update { it.copy(statusMessage = null, lastError = null) }
    }

    fun shouldNotifyForManifest(manifest: ReleaseManifest): Boolean {
        val signature = buildManifestSignature(manifest)
        val lastNotified = prefs.getString(KEY_LAST_NOTIFIED_SIGNATURE, null)
        return lastNotified != signature
    }

    fun recordNotifiedManifest(manifest: ReleaseManifest) {
        prefs.edit().putString(KEY_LAST_NOTIFIED_SIGNATURE, buildManifestSignature(manifest)).apply()
    }

    private fun buildManifestSignature(manifest: ReleaseManifest): String {
        return manifest.app?.let { "${it.versionCode}:${it.versionName}:${it.sha256.take(8)}" } ?: "none"
    }

    private fun recomputeFlags(state: UpdateUiState): UpdateUiState {
        val remote = state.manifest?.app
        if (remote == null) {
            return state.copy(updateAvailable = false, isDowngrade = false)
        }
        return state.copy(
            updateAvailable = UpdateVersionComparator.isUpdateAvailable(
                installedVersionCode = state.installedVersionCode,
                installedVersionName = state.installedVersionName,
                remote = remote
            ),
            isDowngrade = UpdateVersionComparator.isDowngrade(
                installedVersionCode = state.installedVersionCode,
                installedVersionName = state.installedVersionName,
                remote = remote
            )
        )
    }

    private suspend fun handleApkDowngrade(
        activityContext: Context,
        verifiedApk: File,
        targetVersionName: String
    ): Result<Unit> {
        val savedName = "PlaylistRX-v$targetVersionName.apk"
        val savedToDownloads = withContext(Dispatchers.IO) {
            runCatching {
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    val values = ContentValues().apply {
                        put(MediaStore.Downloads.DISPLAY_NAME, savedName)
                        put(MediaStore.Downloads.MIME_TYPE, APK_MIME_TYPE)
                        put(MediaStore.Downloads.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS)
                        put(MediaStore.Downloads.IS_PENDING, 1)
                    }
                    val resolver = appContext.contentResolver
                    val uri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values)
                        ?: error("Unable to create Downloads entry")
                    resolver.openOutputStream(uri)?.use { out ->
                        verifiedApk.inputStream().use { inp -> inp.copyTo(out) }
                    }
                    values.clear()
                    values.put(MediaStore.Downloads.IS_PENDING, 0)
                    resolver.update(uri, values, null, null)
                } else {
                    @Suppress("DEPRECATION")
                    val dir = Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_DOWNLOADS)
                    if (!dir.exists()) dir.mkdirs()
                    verifiedApk.copyTo(File(dir, savedName), overwrite = true)
                }
            }.isSuccess
        }

        if (!savedToDownloads) {
            _uiState.update {
                it.copy(
                    downloadProgress = null,
                    lastError = "Unable to save v$targetVersionName APK to Downloads for downgrade."
                )
            }
            return Result.failure(IllegalStateException("Downgrade save failed"))
        }

        return try {
            withContext(Dispatchers.Main) {
                val uninstallIntent = Intent(Intent.ACTION_DELETE, Uri.parse("package:${appContext.packageName}")).apply {
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                }
                activityContext.startActivity(uninstallIntent)
            }
            _uiState.update {
                it.copy(
                    downloadProgress = null,
                    statusMessage = "Saved $savedName to Downloads. Uninstall current version, then open $savedName in Downloads to finish downgrading."
                )
            }
            Result.success(Unit)
        } catch (t: Throwable) {
            _uiState.update {
                it.copy(
                    downloadProgress = null,
                    lastError = "Saved $savedName to Downloads, but could not launch uninstaller: ${t.message}"
                )
            }
            Result.failure(t)
        }
    }

    private fun readInstalledVersion(): Pair<Long, String> {
        return try {
            val info = appContext.packageManager.getPackageInfo(appContext.packageName, 0)
            val code = PackageInfoCompat.getLongVersionCode(info)
            val name = info.versionName ?: "1.0.0"
            code to name
        } catch (t: Throwable) {
            Log.w(TAG, "Unable to read PackageInfo version", t)
            1L to "1.0.0"
        }
    }

    private fun loadCachedManifest(): ReleaseManifest? {
        val raw = prefs.getString(KEY_CACHED_MANIFEST, null) ?: return null
        return runCatching {
            json.decodeFromString(ReleaseManifest.serializer(), raw)
        }.getOrNull()
    }

    private fun saveCachedManifest(manifest: ReleaseManifest) {
        prefs.edit().putString(KEY_CACHED_MANIFEST, json.encodeToString(ReleaseManifest.serializer(), manifest)).apply()
    }

    private fun sanitizeFilename(raw: String, fallback: String): String {
        val base = raw.substringAfterLast('/').substringAfterLast('\\').trim()
        return base.replace(Regex("[^A-Za-z0-9._-]"), "_").ifBlank { fallback }
    }

    companion object {
        private const val TAG = "PlaylistRxUpdater"
        private const val PREFS_NAME = "playlistrx_update_prefs"
        private const val KEY_BRANCH = "branch"
        private const val KEY_AUTO_CHECK = "auto_check_enabled"
        private const val KEY_LAST_CHECKED_MS = "last_checked_ms"
        private const val KEY_CACHED_MANIFEST = "cached_manifest_json"
        private const val KEY_LAST_NOTIFIED_SIGNATURE = "last_notified_signature"

        private const val UPDATES_DIR_NAME = "updates"
        private const val APK_MIME_TYPE = "application/vnd.android.package-archive"
        private const val DEFAULT_STALE_INTERVAL_MS = 6L * 60L * 60L * 1000L
    }
}
