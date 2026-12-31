package com.playlistrx.app.data.spotify

import com.playlistrx.app.domain.ManagedPlaylistRole

/**
 * Strict write-safety allowlist enforcing PlaylistRX's core rule:
 * - Track writes (clear/replace/add/description) are ONLY permitted on the verified [RX] Master,
 *   [RX] Radio, and user-created custom [RX] playlists.
 * - [RX] Songs I Hear Too Much is strictly READ-ONLY for tracks (user curates it manually).
 * - Cover image uploads are ONLY permitted on verified [RX] playlists owned by the current user.
 * - Any other playlist ID or non-[RX]-prefixed playlist name throws [SecurityException].
 */
class ManagedPlaylistGuard(private val currentUserId: String) {

    data class RegisteredPlaylist(
        val role: ManagedPlaylistRole?,
        val id: String,
        val name: String,
        val ownerId: String,
        val customId: String? = null
    )

    private val byId = linkedMapOf<String, RegisteredPlaylist>()
    private val byRole = linkedMapOf<ManagedPlaylistRole, RegisteredPlaylist>()
    private val byCustomId = linkedMapOf<String, RegisteredPlaylist>()

    fun register(role: ManagedPlaylistRole, id: String, name: String, ownerId: String) {
        if (id.isBlank()) {
            throw SecurityException("Refusing to register blank playlist ID for ${role.displayTitle}")
        }
        if (!name.startsWith("[RX]")) {
            throw SecurityException(
                "Safety block: Playlist '$name' ($id) does not start with [RX] prefix and cannot be modified."
            )
        }
        if (ownerId.isNotBlank() && currentUserId.isNotBlank() && ownerId != currentUserId) {
            throw SecurityException(
                "Safety block: Playlist '$name' ($id) is owned by '$ownerId', not current user '$currentUserId'."
            )
        }
        val entry = RegisteredPlaylist(role = role, id = id, name = name, ownerId = ownerId)
        byId[id] = entry
        byRole[role] = entry
    }

    fun registerCustom(customId: String, id: String, name: String, ownerId: String) {
        if (customId.isBlank()) {
            throw SecurityException("Refusing to register blank custom playlist key")
        }
        if (id.isBlank()) {
            throw SecurityException("Refusing to register blank playlist ID for custom playlist '$name'")
        }
        if (!name.startsWith("[RX]")) {
            throw SecurityException(
                "Safety block: Custom playlist '$name' ($id) does not start with [RX] prefix and cannot be modified."
            )
        }
        if (ownerId.isNotBlank() && currentUserId.isNotBlank() && ownerId != currentUserId) {
            throw SecurityException(
                "Safety block: Custom playlist '$name' ($id) is owned by '$ownerId', not current user '$currentUserId'."
            )
        }
        val entry = RegisteredPlaylist(role = null, id = id, name = name, ownerId = ownerId, customId = customId)
        byId[id] = entry
        byCustomId[customId] = entry
    }

    fun idFor(role: ManagedPlaylistRole): String? = byRole[role]?.id

    fun idForCustom(customId: String): String? = byCustomId[customId]?.id

    fun registeredFor(id: String): RegisteredPlaylist? = byId[id]

    fun requireTrackWriteAllowed(playlistId: String): RegisteredPlaylist {
        val registered = byId[playlistId]
            ?: throw SecurityException(
                "Safety block: Attempted to modify tracks of non-managed playlist '$playlistId'. " +
                    "PlaylistRX only edits [RX] Master, [RX] Radio, and custom [RX] playlists."
            )
        if (registered.role == ManagedPlaylistRole.TOO_MUCH) {
            throw SecurityException(
                "Safety block: Attempted to modify tracks of '${registered.name}'. " +
                    "Songs I Hear Too Much is strictly read-only for tracks."
            )
        }
        if (!registered.name.startsWith("[RX]")) {
            throw SecurityException("Safety block: Playlist '${registered.name}' is missing [RX] prefix.")
        }
        return registered
    }

    fun requireCoverWriteAllowed(playlistId: String): RegisteredPlaylist {
        val registered = byId[playlistId]
            ?: throw SecurityException(
                "Safety block: Attempted to upload cover to non-managed playlist '$playlistId'. " +
                    "PlaylistRX only touches its [RX] playlists."
            )
        if (!registered.name.startsWith("[RX]")) {
            throw SecurityException("Safety block: Playlist '${registered.name}' is missing [RX] prefix.")
        }
        return registered
    }

    fun registeredCount(): Int = byId.size
}
