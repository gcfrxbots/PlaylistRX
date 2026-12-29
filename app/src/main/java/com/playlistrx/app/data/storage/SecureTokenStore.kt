package com.playlistrx.app.data.storage

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import androidx.datastore.core.DataStore
import androidx.datastore.preferences.core.Preferences
import androidx.datastore.preferences.core.edit
import androidx.datastore.preferences.core.stringPreferencesKey
import androidx.datastore.preferences.preferencesDataStore
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import java.security.KeyStore
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

private val Context.tokenDataStore: DataStore<Preferences> by preferencesDataStore(name = "playlistrx_auth")

@Serializable
data class StoredTokens(
    val accessToken: String,
    val refreshToken: String,
    val expiresAtEpochMs: Long,
    val scope: String = "",
    val tokenType: String = "Bearer"
) {
    fun isExpired(skewMs: Long = 60_000L): Boolean =
        System.currentTimeMillis() + skewMs >= expiresAtEpochMs
}

@Serializable
data class PendingPkceState(
    val codeVerifier: String,
    val state: String,
    val clientId: String,
    val redirectUri: String,
    val createdAtEpochMs: Long
)

/**
 * Encrypts Spotify OAuth tokens using Android KeyStore (AES/GCM/NoPadding)
 * before storing them in Jetpack DataStore Preferences.
 */
class SecureTokenStore(private val context: Context) {

    private val json = Json { ignoreUnknownKeys = true }
    private val keyTokens = stringPreferencesKey("encrypted_tokens_v1")
    private val keyPkce = stringPreferencesKey("pending_pkce_v1")

    private val keystoreAlias = "playlistrx_token_aes_key"

    private fun getOrCreateKey(): SecretKey {
        val keyStore = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
        val existing = keyStore.getKey(keystoreAlias, null) as? SecretKey
        if (existing != null) return existing

        val generator = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore")
        generator.init(
            KeyGenParameterSpec.Builder(
                keystoreAlias,
                KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT
            )
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .setKeySize(256)
                .build()
        )
        return generator.generateKey()
    }

    private fun encrypt(plainText: String): String {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, getOrCreateKey())
        val iv = cipher.iv
        val encrypted = cipher.doFinal(plainText.toByteArray(Charsets.UTF_8))
        val combined = ByteArray(1 + iv.size + encrypted.size)
        combined[0] = iv.size.toByte()
        System.arraycopy(iv, 0, combined, 1, iv.size)
        System.arraycopy(encrypted, 0, combined, 1 + iv.size, encrypted.size)
        return Base64.encodeToString(combined, Base64.NO_WRAP)
    }

    private fun decrypt(encoded: String): String? {
        return runCatching {
            val combined = Base64.decode(encoded, Base64.NO_WRAP)
            val ivLen = combined[0].toInt() and 0xFF
            val iv = combined.copyOfRange(1, 1 + ivLen)
            val encrypted = combined.copyOfRange(1 + ivLen, combined.size)
            val cipher = Cipher.getInstance("AES/GCM/NoPadding")
            cipher.init(Cipher.DECRYPT_MODE, getOrCreateKey(), GCMParameterSpec(128, iv))
            String(cipher.doFinal(encrypted), Charsets.UTF_8)
        }.getOrNull()
    }

    suspend fun saveTokens(tokens: StoredTokens) {
        val raw = json.encodeToString(tokens)
        val encrypted = encrypt(raw)
        context.tokenDataStore.edit { prefs ->
            prefs[keyTokens] = encrypted
        }
    }

    suspend fun loadTokens(): StoredTokens? {
        val encrypted = context.tokenDataStore.data.map { it[keyTokens] }.first() ?: return null
        val decrypted = decrypt(encrypted) ?: return null
        return runCatching { json.decodeFromString<StoredTokens>(decrypted) }.getOrNull()
    }

    val hasTokensFlow = context.tokenDataStore.data.map { it[keyTokens] != null }

    suspend fun clearTokens() {
        context.tokenDataStore.edit { prefs ->
            prefs.remove(keyTokens)
            prefs.remove(keyPkce)
        }
    }

    suspend fun savePendingPkce(state: PendingPkceState) {
        val raw = json.encodeToString(state)
        val encrypted = encrypt(raw)
        context.tokenDataStore.edit { prefs ->
            prefs[keyPkce] = encrypted
        }
    }

    suspend fun consumePendingPkce(): PendingPkceState? {
        val encrypted = context.tokenDataStore.data.map { it[keyPkce] }.first() ?: return null
        context.tokenDataStore.edit { it.remove(keyPkce) }
        val decrypted = decrypt(encrypted) ?: return null
        return runCatching { json.decodeFromString<PendingPkceState>(decrypted) }.getOrNull()
    }
}
