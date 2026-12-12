package com.badgersmc.queuerestart.paper

import com.badgersmc.queuerestart.common.protocol.PrepareDrainMessage
import com.badgersmc.queuerestart.common.protocol.PrepareDrainResultMessage
import com.badgersmc.queuerestart.common.security.AuthenticatedMessageCodec
import com.badgersmc.queuerestart.common.security.ControlDirection
import org.bukkit.Server
import org.bukkit.entity.Player
import org.bukkit.plugin.Plugin
import org.bukkit.plugin.PluginManager
import org.bukkit.scheduler.BukkitScheduler
import org.bukkit.scheduler.BukkitTask
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.ArgumentMatchers.any
import org.mockito.ArgumentMatchers.eq
import org.mockito.Mockito.doAnswer
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`
import java.util.UUID
import java.util.logging.Logger

class ProxyDrainPreparationTest {
    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `backend acknowledges only observed disable and restores its own suspension`(disableSucceeds: Boolean) {
        val owner = mock(Plugin::class.java)
        val combatLog = mock(Plugin::class.java)
        val server = mock(Server::class.java)
        val manager = mock(PluginManager::class.java)
        val scheduler = mock(BukkitScheduler::class.java)
        val carrier = mock(Player::class.java)
        val task = mock(BukkitTask::class.java)
        val secret = "0123456789abcdef0123456789abcdef"
        val codec = AuthenticatedMessageCodec(secret, nowSeconds = { 1000 })
        val peer = AuthenticatedMessageCodec(secret, nowSeconds = { 1000 })
        val request = PrepareDrainMessage(UUID.randomUUID(), 150)
        var enabled = true
        var reply: PrepareDrainResultMessage? = null
        lateinit var restore: Runnable
        `when`(owner.server).thenReturn(server)
        `when`(owner.logger).thenReturn(Logger.getAnonymousLogger())
        `when`(server.scheduler).thenReturn(scheduler)
        `when`(server.pluginManager).thenReturn(manager)
        `when`(server.onlinePlayers).thenReturn(listOf(carrier))
        `when`(manager.getPlugin("CombatLogX")).thenReturn(combatLog)
        `when`(combatLog.isEnabled).thenAnswer { enabled }
        `when`(scheduler.runTask(eq(owner), any(Runnable::class.java))).thenAnswer {
            it.getArgument<Runnable>(1).run()
            task
        }
        `when`(scheduler.runTaskLater(eq(owner), any(Runnable::class.java), eq(3000L))).thenAnswer {
            restore = it.getArgument(1)
            task
        }
        doAnswer { enabled = !disableSucceeds; null }.`when`(manager).disablePlugin(combatLog)
        doAnswer { enabled = true; null }.`when`(manager).enablePlugin(combatLog)
        doAnswer {
            reply = peer.decode(it.getArgument(2), ControlDirection.BACKEND_TO_PROXY, "smp") as PrepareDrainResultMessage
            if (reply!!.ready) assertFalse(enabled)
            null
        }.`when`(carrier).sendPluginMessage(eq(owner), eq(ProxyMessageListener.CHANNEL), any(ByteArray::class.java))
        val listener = ProxyMessageListener(owner, "smp", RestartExecutor(object : ServerControl {
            override fun shutdown() = error("Preparation must not shut down the backend")
        }), codec)
        listener.onPluginMessageReceived(ProxyMessageListener.CHANNEL, carrier,
            peer.encode(request, ControlDirection.PROXY_TO_BACKEND, "smp"))
        assertEquals(PrepareDrainResultMessage(request.requestId, disableSucceeds), reply)
        restore.run()
        assertTrue(enabled)
    }
}
