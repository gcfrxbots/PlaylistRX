package com.playlistrx.app.updater

import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.provider.Settings
import androidx.core.content.FileProvider
import com.playlistrx.app.BuildConfig
import com.playlistrx.app.domain.UpdateSettings
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.security.MessageDigest
import java.util.concurrent.TimeUnit

@Serializable
data class RemoteVersionInfo(
    val versionCode: Int,
    val versionName: String,
    val apkUrl: String,
    val releaseNotes: String = "",
    val sha256: String? = null,
    val publishedAt: String? = null
)

sealed interface UpdateCheckResult {
    data object Idle : UpdateCheckResult
    data object Checking : UpdateCheckResult
    data class UpToDate(val currentVersion: String) : UpdateCheckResult
    data class Available(val remote: RemoteVersionInfo) : UpdateCheckResult
    data class Downloading(val remote: RemoteVersionInfo, val progress: Float) : UpdateCheckResult
    data class ReadyToInstall(val remote: RemoteVersionInfo, val apkFile: File) : UpdateCheckResult
    data class Error(val message: String) : UpdateCheckResult
}

object UpdateManifestParser {
    private val json = Json { ignoreUnknownKeys = true }

    fun parse(rawJson: String): RemoteVersionInfo =
        json.decodeFromString<RemoteVersionInfo>(rawJson)

    fun isNewer(remote: RemoteVersionInfo, currentVersionCode: Int): Boolean =
        remote.versionCode > currentVersionCode

    fun sha256Hex(file: File): String {
        val digest = MessageDigest.getInstance("SHA-256")
        file.inputStream().use { input ->
            val buf = ByteArray(8192)
            var read = input.read(buf)
            while (read > 0) {
                digest.update(buf, 0, read)
                read = input.read(buf)
            }
        }
        return digest.digest().joinToString("") { "%02x".format(it) }
    }

    fun buildManifestUrl(settings: UpdateSettings): String =
        "https://raw.githubusercontent.com/${settings.repoOwner.trim()}/${settings.repoName.trim()}/${settings.branch.trim()}/release/version.json"
}

class GitHubUpdateManager(
    private val context: Context,
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(20, TimeUnit.SECONDS)
        .readTimeout(60, TimeUnit.SECONDS)
        .followRedirects(true)
        .build()
) {
    private val _state = MutableStateFlow<UpdateCheckResult>(UpdateCheckResult.Idle)
    val state: StateFlow<UpdateCheckResult> = _state.asStateFlow()

    suspend fun checkForUpdate(settings: UpdateSettings, silentIfCurrent: Boolean = false): UpdateCheckResult {
        if (!silentIfCurrent) {
            _state.value = UpdateCheckResult.Checking
        }
        val result = withContext(Dispatchers.IO) {
            try {
                val url = UpdateManifestParser.buildManifestUrl(settings)
                val req = Request.Builder()
                    .url(url)
                    .header("Cache-Control", "no-cache")
                    .build()
                httpClient.newCall(req).execute().use { resp ->
                    if (!resp.isSuccessful) {
                        return@withContext UpdateCheckResult.Error(
                            "Could not reach GitHub update feed (HTTP ${resp.code})."
                        )
                    }
                    val body = resp.body?.string().orEmpty()
                    val remote = UpdateManifestParser.parse(body)
                    if (UpdateManifestParser.isNewer(remote, BuildConfig.VERSION_CODE)) {
                        UpdateCheckResult.Available(remote)
                    } else {
                        UpdateCheckResult.UpToDate(BuildConfig.VERSION_NAME)
                    }
                }
            } catch (e: Exception) {
                UpdateCheckResult.Error(e.message ?: "Update check failed")
            }
        }
        if (!silentIfCurrent || result is UpdateCheckResult.Available) {
            _state.value = result
        }
        return result
    }

    suspend fun downloadUpdate(remote: RemoteVersionInfo): UpdateCheckResult {
        _state.value = UpdateCheckResult.Downloading(remote, 0f)
        val result = withContext(Dispatchers.IO) {
            try {
                val updatesDir = File(context.cacheDir, "updates").apply { mkdirs() }
                val targetFile = File(updatesDir, "PlaylistRX-update.apk")
                if (targetFile.exists()) targetFile.delete()

                val req = Request.Builder().url(remote.apkUrl).build()
                httpClient.newCall(req).execute().use { resp ->
                    if (!resp.isSuccessful) {
                        return@withContext UpdateCheckResult.Error(
                            "APK download failed (HTTP ${resp.code})."
                        )
                    }
                    val body = resp.body ?: return@withContext UpdateCheckResult.Error("Empty APK download.")
                    val total = body.contentLength()
                    var downloaded = 0L

                    body.byteStream().use { input ->
                        targetFile.outputStream().use { output ->
                            val buf = ByteArray(16_384)
                            var read = input.read(buf)
                            while (read != -1) {
                                output.write(buf, 0, read)
                                downloaded += read
                                if (total > 0) {
                                    _state.value = UpdateCheckResult.Downloading(
                                        remote,
                                        (downloaded.toFloat() / total.toFloat()).coerceIn(0f, 1f)
                                    )
                                }
                                read = input.read(buf)
                            }
                        }
                    }
                }

                // Verify SHA-256 checksum if provided in version.json
                val expected = remote.sha256?.trim()?.lowercase()
                if (!expected.isNullOrBlank()) {
                    val actual = UpdateManifestParser.sha256Hex(targetFile).lowercase()
                    if (actual != expected) {
                        targetFile.delete()
                        return@withContext UpdateCheckResult.Error(
                            "Downloaded APK failed SHA-256 integrity check."
                        )
                    }
                }

                UpdateCheckResult.ReadyToInstall(remote, targetFile)
            } catch (e: Exception) {
                UpdateCheckResult.Error(e.message ?: "APK download error")
            }
        }
        _state.value = result
        return result
    }

    fun installApk(apkFile: File): Boolean {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O &&
            !context.packageManager.canRequestPackageInstalls()
        ) {
            val settingsIntent = Intent(
                Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES,
                Uri.parse("package:${context.packageName}")
            ).apply {
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
            context.startActivity(settingsIntent)
            return false
        }

        val uri = FileProvider.getUriForFile(
            context,
            "${context.packageName}.fileprovider",
            apkFile
        )
        val installIntent = Intent(Intent.ACTION_VIEW).apply {
            setDataAndType(uri, "application/vnd.android.package-archive")
            addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }
        context.startActivity(installIntent)
        return true
    }

    fun resetToIdle() {
        _state.value = UpdateCheckResult.Idle
    }
}
