package com.playlistrx.app

import com.playlistrx.app.data.spotify.ManagedPlaylistGuard
import com.playlistrx.app.domain.ManagedPlaylistRole
import org.junit.Assert.assertEquals
import org.junit.Test

class ManagedPlaylistGuardTest {

    @Test
    fun allowsTrackWritesOnlyForMasterAndRadio() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.register(ManagedPlaylistRole.MASTER, "pl_m", "[RX] Master", "user_123")
        guard.register(ManagedPlaylistRole.RADIO, "pl_r", "[RX] Radio", "user_123")
        guard.register(ManagedPlaylistRole.TOO_MUCH, "pl_t", "[RX] Songs I Hear Too Much", "user_123")

        assertEquals(ManagedPlaylistRole.MASTER, guard.requireTrackWriteAllowed("pl_m").role)
        assertEquals(ManagedPlaylistRole.RADIO, guard.requireTrackWriteAllowed("pl_r").role)
    }

    @Test(expected = SecurityException::class)
    fun blocksTrackWritesToTooMuchPlaylist() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.register(ManagedPlaylistRole.TOO_MUCH, "pl_t", "[RX] Songs I Hear Too Much", "user_123")
        guard.requireTrackWriteAllowed("pl_t")
    }

    @Test(expected = SecurityException::class)
    fun blocksTrackWritesToArbitraryUserPlaylist() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.register(ManagedPlaylistRole.MASTER, "pl_m", "[RX] Master", "user_123")
        guard.requireTrackWriteAllowed("pl_chill_user_playlist")
    }

    @Test(expected = SecurityException::class)
    fun blocksRegistrationWithoutRxPrefix() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.register(ManagedPlaylistRole.MASTER, "pl_x", "Chill Vibes", "user_123")
    }

    @Test(expected = SecurityException::class)
    fun blocksRegistrationOwnedByAnotherUser() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.register(ManagedPlaylistRole.MASTER, "pl_x", "[RX] Master", "someone_else")
    }

    @Test
    fun allowsCoverWritesForAllThreeRxPlaylistsAndBlocksOthers() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.register(ManagedPlaylistRole.MASTER, "pl_m", "[RX] Master", "user_123")
        guard.register(ManagedPlaylistRole.RADIO, "pl_r", "[RX] Radio", "user_123")
        guard.register(ManagedPlaylistRole.TOO_MUCH, "pl_t", "[RX] Songs I Hear Too Much", "user_123")

        assertEquals("pl_m", guard.requireCoverWriteAllowed("pl_m").id)
        assertEquals("pl_r", guard.requireCoverWriteAllowed("pl_r").id)
        assertEquals("pl_t", guard.requireCoverWriteAllowed("pl_t").id)

        var threw = false
        try {
            guard.requireCoverWriteAllowed("pl_other")
        } catch (_: SecurityException) {
            threw = true
        }
        assertEquals(true, threw)
    }

    @Test
    fun allowsCustomRxPlaylistWritesAndBlocksNonRxCustomNames() {
        val guard = ManagedPlaylistGuard("user_123")
        guard.registerCustom("c1", "pl_custom_1", "[RX] Workout Mix", "user_123")
        assertEquals("c1", guard.requireTrackWriteAllowed("pl_custom_1").customId)
        assertEquals("pl_custom_1", guard.requireCoverWriteAllowed("pl_custom_1").id)

        var threw = false
        try {
            guard.registerCustom("c2", "pl_bad", "Workout Mix", "user_123")
        } catch (_: SecurityException) {
            threw = true
        }
        assertEquals(true, threw)
    }
}
