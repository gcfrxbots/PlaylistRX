package com.playlistrx.app.data.spotify

import android.content.Context
import android.content.Intent
import android.net.Uri
import android.util.Base64
import androidx.browser.customtabs.CustomTabsIntent
import com.playlistrx.app.data.storage.PendingPkceState
import com.playlistrx.app.data.storage.SecureTokenStore
import com.playlistrx.app.data.storage.StoredTokens
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import okhttp3.FormBody
import okhttp3.OkHttpClient
import okhttp3.Request
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.concurrent.TimeUnit

@Serializable
private data class SpotifyTokenResponse(
    @SerialName("access_token") val accessToken: String,
    @SerialName("token_type") val tokenType: String = "Bearer",
    val scope: String = "",
    @SerialName("expires_in") val expiresIn: Long = 3600L,
    @SerialName("refresh_token") val refreshToken: String? = null
)

class SpotifyAuthException(message: String, cause: Throwable? = null) : Exception(message, cause)

/**
 * Spotify OAuth 2.0 Authorization Code Flow with PKCE (no client secret needed on Android).
 * Opens Chrome Custom Tabs and handles the custom URI scheme redirect (playlistrx://callback).
 */
class SpotifyAuthManager(
    private val context: Context,
    private val tokenStore: SecureTokenStore,
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(20, TimeUnit.SECONDS)
        .readTimeout(20, TimeUnit.SECONDS)
        .build()
) {
    private val json = Json { ignoreUnknownKeys = true }
    private val refreshMutex = Mutex()

    val isAuthenticatedFlow = tokenStore.hasTokensFlow

    suspend fun startLogin(clientId: String, redirectUri: String) {
        val cleanClientId = clientId.trim()
        val cleanRedirect = redirectUri.trim()
        require(cleanClientId.isNotEmpty()) { "Spotify Client ID is required." }
        require(cleanRedirect.isNotEmpty()) { "Redirect URI is required." }

        val codeVerifier = generateCodeVerifier()
        val codeChallenge = generateCodeChallenge(codeVerifier)
        val state = generateRandomState()

        tokenStore.savePendingPkce(
            PendingPkceState(
                codeVerifier = codeVerifier,
                state = state,
                clientId = cleanClientId,
                redirectUri = cleanRedirect,
                createdAtEpochMs = System.currentTimeMillis()
            )
        )

        val authUri = Uri.parse(AUTHORIZE_URL).buildUpon()
            .appendQueryParameter("client_id", cleanClientId)
            .appendQueryParameter("response_type", "code")
            .appendQueryParameter("redirect_uri", cleanRedirect)
            .appendQueryParameter("code_challenge_method", "S256")
            .appendQueryParameter("code_challenge", codeChallenge)
            .appendQueryParameter("state", state)
            .appendQueryParameter("scope", SCOPES)
            .appendQueryParameter("show_dialog", "false")
            .build()

        withContext(Dispatchers.Main) {
            try {
                val customTabs = CustomTabsIntent.Builder()
                    .setShowTitle(true)
                    .build()
                customTabs.intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                customTabs.launchUrl(context, authUri)
            } catch (_: Exception) {
                val fallback = Intent(Intent.ACTION_VIEW, authUri).apply {
                    addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                }
                context.startActivity(fallback)
            }
        }
    }

    suspend fun handleRedirectUri(uri: Uri): StoredTokens {
        val error = uri.getQueryParameter("error")
        if (!error.isNullOrBlank()) {
            throw SpotifyAuthException(
                if (error == "access_denied") "Spotify login was cancelled."
                else "Spotify authorization error: $error"
            )
        }

        val code = uri.getQueryParameter("code")
            ?: throw SpotifyAuthException("No authorization code returned by Spotify.")
        val returnedState = uri.getQueryParameter("state")

        val pending = tokenStore.consumePendingPkce()
            ?: throw SpotifyAuthException("Login session expired. Please tap Connect Spotify again.")

        if (pending.state != returnedState) {
            throw SpotifyAuthException("Security check failed (state mismatch). Please try again.")
        }

        val form = FormBody.Builder()
            .add("client_id", pending.clientId)
            .add("grant_type", "authorization_code")
            .add("code", code)
            .add("redirect_uri", pending.redirectUri)
            .add("code_verifier", pending.codeVerifier)
            .build()

        val tokenResp = executeTokenRequest(form)
        val refreshToken = tokenResp.refreshToken
            ?: throw SpotifyAuthException("Spotify did not return a refresh token.")

        val stored = StoredTokens(
            accessToken = tokenResp.accessToken,
            refreshToken = refreshToken,
            expiresAtEpochMs = System.currentTimeMillis() + (tokenResp.expiresIn * 1000L),
            scope = tokenResp.scope,
            tokenType = tokenResp.tokenType
        )
        tokenStore.saveTokens(stored)
        return stored
    }

    suspend fun getValidAccessToken(clientId: String, forceRefresh: Boolean = false): String {
        return refreshMutex.withLock {
            val current = tokenStore.loadTokens()
                ?: throw SpotifyAuthException("Not signed in to Spotify.")

            if (!forceRefresh && !current.isExpired()) {
                return@withLock current.accessToken
            }

            if (current.refreshToken.isBlank()) {
                throw SpotifyAuthException("Session expired. Please reconnect Spotify.")
            }

            val form = FormBody.Builder()
                .add("client_id", clientId.trim())
                .add("grant_type", "refresh_token")
                .add("refresh_token", current.refreshToken)
                .build()

            val refreshed = try {
                executeTokenRequest(form)
            } catch (e: SpotifyAuthException) {
                if (e.message?.contains("invalid_grant", ignoreCase = true) == true) {
                    tokenStore.clearTokens()
                }
                throw e
            }

            val updated = StoredTokens(
                accessToken = refreshed.accessToken,
                refreshToken = refreshed.refreshToken ?: current.refreshToken,
                expiresAtEpochMs = System.currentTimeMillis() + (refreshed.expiresIn * 1000L),
                scope = refreshed.scope.ifBlank { current.scope },
                tokenType = refreshed.tokenType
            )
            tokenStore.saveTokens(updated)
            updated.accessToken
        }
    }

    suspend fun logout() {
        tokenStore.clearTokens()
    }

    private suspend fun executeTokenRequest(body: FormBody): SpotifyTokenResponse =
        withContext(Dispatchers.IO) {
            val request = Request.Builder()
                .url(TOKEN_URL)
                .post(body)
                .header("Accept", "application/json")
                .build()

            httpClient.newCall(request).execute().use { response ->
                val raw = response.body?.string().orEmpty()
                if (!response.isSuccessful) {
                    throw SpotifyAuthException(
                        "Spotify token error (${response.code}): ${raw.take(220)}"
                    )
                }
                json.decodeFromString<SpotifyTokenResponse>(raw)
            }
        }

    private fun generateCodeVerifier(): String {
        val bytes = ByteArray(64)
        SecureRandom().nextBytes(bytes)
        return Base64.encodeToString(bytes, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
    }

    private fun generateCodeChallenge(verifier: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(verifier.toByteArray(Charsets.US_ASCII))
        return Base64.encodeToString(digest, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
    }

    private fun generateRandomState(): String {
        val bytes = ByteArray(18)
        SecureRandom().nextBytes(bytes)
        return Base64.encodeToString(bytes, Base64.URL_SAFE or Base64.NO_WRAP or Base64.NO_PADDING)
    }

    companion object {
        const val AUTHORIZE_URL = "https://accounts.spotify.com/authorize"
        const val TOKEN_URL = "https://accounts.spotify.com/api/token"
        const val SCOPES = "playlist-read-private playlist-read-collaborative " +
            "playlist-modify-public playlist-modify-private " +
            "user-top-read user-library-read ugc-image-upload user-read-private"
    }
}
