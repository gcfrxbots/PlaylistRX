package com.playlistrx.app.updater

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import java.security.MessageDigest
import java.util.concurrent.TimeUnit

@Serializable
data class ReleaseManifest(
    val schemaVersion: Int = 1,
    val repo: String = UpdateRepositoryClient.REPO,
    val branch: String = UpdateRepositoryClient.DEFAULT_BRANCH,
    val updatedAtUtc: String = "",
    val app: AppReleaseArtifact? = null
)

@Serializable
data class AppReleaseArtifact(
    val versionCode: Int,
    val versionName: String,
    val file: String,
    val downloadUrl: String,
    val sha256: String,
    val sizeBytes: Long = 0L,
    val notes: String = ""
)

object UpdateVersionComparator {

    fun compareSemVer(a: String, b: String): Int {
        val partsA = parseNumericSegments(a)
        val partsB = parseNumericSegments(b)
        val maxLen = maxOf(partsA.size, partsB.size)
        for (i in 0 until maxLen) {
            val segA = partsA.getOrElse(i) { 0 }
            val segB = partsB.getOrElse(i) { 0 }
            if (segA != segB) return segA.compareTo(segB)
        }
        return 0
    }

    fun isUpdateAvailable(
        installedVersionCode: Long,
        installedVersionName: String,
        remote: AppReleaseArtifact
    ): Boolean {
        val remoteCode = remote.versionCode.toLong()
        if (remoteCode != installedVersionCode) return true
        return compareSemVer(remote.versionName, installedVersionName) != 0
    }

    fun isDowngrade(
        installedVersionCode: Long,
        installedVersionName: String,
        remote: AppReleaseArtifact
    ): Boolean {
        val remoteCode = remote.versionCode.toLong()
        if (remoteCode < installedVersionCode) return true
        if (remoteCode > installedVersionCode) return false
        return compareSemVer(remote.versionName, installedVersionName) < 0
    }

    private fun parseNumericSegments(raw: String): List<Int> {
        val cleaned = raw.trim().removePrefix("v").removePrefix("V")
        val corePart = cleaned.substringBefore('+')
        return corePart.split('.', '-', '_')
            .mapNotNull { token ->
                val digits = token.takeWhile { it.isDigit() }
                if (digits.isNotEmpty()) digits.toIntOrNull() else null
            }
    }
}

class UpdateRepositoryClient(
    private val httpClient: OkHttpClient = defaultHttpClient(),
    private val json: Json = defaultJson
) {
    suspend fun fetchManifest(url: String): Result<ReleaseManifest> = withContext(Dispatchers.IO) {
        runCatching {
            val bustUrl = if (url.contains('?')) {
                "$url&_t=${System.currentTimeMillis()}"
            } else {
                "$url?_t=${System.currentTimeMillis()}"
            }
            val request = Request.Builder()
                .url(bustUrl)
                .header("Cache-Control", "no-cache")
                .header("Accept", "application/json")
                .get()
                .build()

            httpClient.newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    throw IOException("HTTP ${response.code} fetching update manifest from $url")
                }
                val body = response.body?.string()
                    ?: throw IOException("Empty update manifest response from $url")
                json.decodeFromString(ReleaseManifest.serializer(), body)
            }
        }
    }

    suspend fun downloadVerifiedFile(
        downloadUrl: String,
        expectedSha256: String,
        destinationFile: File,
        expectedSizeBytes: Long = 0L,
        onProgress: (downloadedBytes: Long, totalBytes: Long) -> Unit = { _, _ -> }
    ): Result<File> = withContext(Dispatchers.IO) {
        val parent = destinationFile.parentFile
        if (parent != null && !parent.exists()) {
            parent.mkdirs()
        }
        val tempFile = File(parent ?: File("."), "${destinationFile.name}.tmp")
        if (tempFile.exists()) tempFile.delete()

        try {
            val normalizedExpected = expectedSha256.trim().lowercase()
            if (normalizedExpected.isBlank()) {
                return@withContext Result.failure(
                    IllegalStateException("Missing expected SHA-256 checksum for $downloadUrl")
                )
            }

            val bustUrl = if (downloadUrl.contains('?')) {
                "$downloadUrl&_t=${System.currentTimeMillis()}"
            } else {
                "$downloadUrl?_t=${System.currentTimeMillis()}"
            }

            val request = Request.Builder()
                .url(bustUrl)
                .header("Cache-Control", "no-cache")
                .get()
                .build()

            httpClient.newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    throw IOException("HTTP ${response.code} downloading $downloadUrl")
                }
                val body = response.body ?: throw IOException("Empty body downloading $downloadUrl")
                val headerLen = body.contentLength().takeIf { it > 0L } ?: 0L
                val totalBytes = if (headerLen > 0L) headerLen else expectedSizeBytes

                val digest = MessageDigest.getInstance("SHA-256")
                val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
                var downloaded = 0L

                body.byteStream().use { input ->
                    FileOutputStream(tempFile).use { output ->
                        while (true) {
                            val read = input.read(buffer)
                            if (read == -1) break
                            output.write(buffer, 0, read)
                            digest.update(buffer, 0, read)
                            downloaded += read
                            onProgress(downloaded, totalBytes)
                        }
                        output.fd.sync()
                    }
                }

                val actualSha256 = digest.digest().toHexLower()
                if (!actualSha256.equals(normalizedExpected, ignoreCase = true)) {
                    tempFile.delete()
                    return@withContext Result.failure(
                        IllegalStateException(
                            "SHA-256 mismatch for ${destinationFile.name}: expected $normalizedExpected, got $actualSha256"
                        )
                    )
                }
            }

            if (destinationFile.exists()) destinationFile.delete()
            if (!tempFile.renameTo(destinationFile)) {
                tempFile.copyTo(destinationFile, overwrite = true)
                tempFile.delete()
            }
            Result.success(destinationFile)
        } catch (t: Throwable) {
            tempFile.delete()
            Result.failure(t)
        }
    }

    companion object {
        const val REPO = "gcfrxbots/PlaylistRX"
        const val DEFAULT_BRANCH = "main"

        fun manifestUrl(branch: String = DEFAULT_BRANCH): String {
            val targetBranch = if (branch.trim().equals("dev", ignoreCase = true)) "dev" else "main"
            return "https://raw.githubusercontent.com/$REPO/$targetBranch/Releases/manifest.json"
        }

        fun resolveBranchUrl(url: String, branch: String): String {
            val targetBranch = if (branch.trim().equals("dev", ignoreCase = true)) "dev" else "main"
            return url.replace(Regex("/(main|dev)/Releases/"), "/$targetBranch/Releases/")
        }

        fun computeSha256Hex(file: File): String {
            val digest = MessageDigest.getInstance("SHA-256")
            val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
            FileInputStream(file).use { input ->
                while (true) {
                    val read = input.read(buffer)
                    if (read == -1) break
                    digest.update(buffer, 0, read)
                }
            }
            return digest.digest().toHexLower()
        }

        private val defaultJson = Json {
            ignoreUnknownKeys = true
            prettyPrint = false
        }

        private fun defaultHttpClient(): OkHttpClient = OkHttpClient.Builder()
            .connectTimeout(15, TimeUnit.SECONDS)
            .readTimeout(45, TimeUnit.SECONDS)
            .followRedirects(true)
            .build()
    }
}

private fun ByteArray.toHexLower(): String {
    val chars = CharArray(size * 2)
    val hex = "0123456789abcdef"
    for (i in indices) {
        val v = this[i].toInt() and 0xFF
        chars[i * 2] = hex[v ushr 4]
        chars[i * 2 + 1] = hex[v and 0x0F]
    }
    return String(chars)
}
