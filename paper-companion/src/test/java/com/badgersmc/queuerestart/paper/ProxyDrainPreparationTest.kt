package com.badgersmc.queuerestart.paper

import com.badgersmc.queuerestart.common.protocol.PrepareDrainMessage
import com.badgersmc.queuerestart.common.protocol.PrepareDrainResultMessage
import com.badgersmc.queuerestart.common.security.AuthenticatedMessageCodec
import com.badgersmc.queuerestart.common.security.ControlDirection
import org.bukkit.Server
import org.bukkit.entity.Player
import org.bukkit.event.server.PluginEnableEvent
import org.bukkit.plugin.Plugin
import org.bukkit.plugin.PluginManager
import org.bukkit.scheduler.BukkitScheduler
import org.bukkit.scheduler.BukkitTask
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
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
    private class Timer(val action: Runnable) {
        val task = mock(BukkitTask::class.java)
        var cancelled = false
        init {
            doAnswer { cancelled = true; null }.`when`(task).cancel()
            `when`(task.isCancelled).thenAnswer { cancelled }
        }
    }

    private val combatLog = mock(Plugin::class.java)
    private val carrier = mock(Player::class.java)
    private val secret = "0123456789abcdef0123456789abcdef"
    private val peer = AuthenticatedMessageCodec(secret, nowSeconds = { 1000 })
    private val timers = mutableListOf<Timer>()
    private var installed: Plugin? = combatLog
    private var enabled = true
    private var stateReadable = true
    private var disable: () -> Unit = { enabled = false }
    private var enableCalls = 0
    private var schedulerDown = false
    private var reply: PrepareDrainResultMessage? = null
    private val listener: ProxyMessageListener

    init {
        val owner = mock(Plugin::class.java)
        val server = mock(Server::class.java)
        val manager = mock(PluginManager::class.java)
        val scheduler = mock(BukkitScheduler::class.java)
        val task = mock(BukkitTask::class.java)
        val codec = AuthenticatedMessageCodec(secret, nowSeconds = { 1000 })
        `when`(owner.server).thenReturn(server)
        `when`(owner.logger).thenReturn(Logger.getAnonymousLogger())
        `when`(server.scheduler).thenReturn(scheduler)
        `when`(server.pluginManager).thenReturn(manager)
        `when`(server.onlinePlayers).thenReturn(listOf(carrier))
        `when`(manager.getPlugin("CombatLogX")).thenAnswer { installed }
        `when`(combatLog.isEnabled).thenAnswer { check(stateReadable); enabled }
        `when`(scheduler.runTask(eq(owner), any(Runnable::class.java))).thenAnswer {
            it.getArgument<Runnable>(1).run()
            task
        }
        `when`(scheduler.runTaskLater(eq(owner), any(Runnable::class.java), eq(3000L))).thenAnswer {
            check(!schedulerDown)
            Timer(it.getArgument(1)).also(timers::add).task
        }
        doAnswer { disable(); null }.`when`(manager).disablePlugin(combatLog)
        doAnswer { enableCalls++; enabled = true; null }.`when`(manager).enablePlugin(combatLog)
        doAnswer {
            reply = peer.decode(it.getArgument(2), ControlDirection.BACKEND_TO_PROXY, "smp") as PrepareDrainResultMessage
            if (reply!!.ready && installed === combatLog) assertFalse(enabled)
            null
        }.`when`(carrier).sendPluginMessage(eq(owner), eq(ProxyMessageListener.CHANNEL), any(ByteArray::class.java))
        listener = ProxyMessageListener(owner, "smp", RestartExecutor(object : ServerControl {
            override fun shutdown() = error("Preparation must not shut down the backend")
        }), codec)
    }

    private fun prepare(expected: Boolean) {
        val request = PrepareDrainMessage(UUID.randomUUID(), 150)
        listener.onPluginMessageReceived(ProxyMessageListener.CHANNEL, carrier,
            peer.encode(request, ControlDirection.PROXY_TO_BACKEND, "smp"))
        assertEquals(PrepareDrainResultMessage(request.requestId, expected), reply)
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `backend acknowledges only observed disable and restores its own suspension`(disableSucceeds: Boolean) {
        disable = { enabled = !disableSucceeds }
        prepare(disableSucceeds)
        timers.single().action.run()
        assertTrue(enabled)
    }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `a failed disable must not undo a later administrative disable`(throws: Boolean) {
        disable = { if (throws) error("failed before disabling") }
        prepare(false)
        assertTrue(enabled)
        enabled = false
        // Even a cancelled callback arriving late must not claim this disable.
        timers.single().action.run()
        assertEquals(0, enableCalls)
        assertTrue(timers.single().cancelled)
        prepare(true)
        assertEquals(1, timers.size)
    }

    @Test
    fun `exception after disabling fails readiness but still protects recovery`() {
        disable = { enabled = false; error("failed after disabling") }
        prepare(false)
        assertFalse(enabled)
        assertFalse(timers.single().cancelled)
        timers.single().action.run()
        assertTrue(enabled)
        assertEquals(1, enableCalls)
    }

    @Test
    fun `an absent or initially disabled plugin needs no restore`() {
        installed = null
        prepare(true)
        installed = combatLog
        enabled = false
        prepare(true)
        assertTrue(timers.isEmpty())
    }

    @Test
    fun `failed scheduling leaves the enabled plugin alone`() {
        schedulerDown = true
        prepare(false)
        assertTrue(enabled)
        assertTrue(timers.isEmpty())
    }

    @Test
    fun `only the newest timer can end a renewed suspension`() {
        prepare(true)
        prepare(true)
        assertTrue(timers.first().cancelled)
        timers.first().action.run()
        assertFalse(enabled)
        timers.last().action.run()
        assertTrue(enabled)
        assertEquals(1, enableCalls)
    }

    @Test
    fun `a failed renewal leaves the original timer effective`() {
        prepare(true)
        schedulerDown = true
        prepare(false)
        assertFalse(timers.single().cancelled)
        timers.single().action.run()
        assertTrue(enabled)
    }

    @Test
    fun `a cancelled timer cannot claim a later suspension`() {
        prepare(true)
        timers.single().task.cancel()
        prepare(true)
        timers.forEach { it.action.run() }
        assertEquals(0, enableCalls)
        assertEquals(1, timers.size)
    }

    @Test
    fun `a replaced plugin no longer belongs to this timer`() {
        prepare(true)
        installed = mock(Plugin::class.java)
        timers.single().action.run()
        assertEquals(0, enableCalls)
    }

    @Test
    fun `an already enabled plugin consumes recovery without enabling again`() {
        prepare(true)
        enabled = true
        timers.single().action.run()
        enabled = false
        timers.single().action.run()
        assertEquals(0, enableCalls)
    }

    private fun notifyEnabled(target: Plugin) {
        val event = mock(PluginEnableEvent::class.java)
        `when`(event.plugin).thenReturn(target)
        listener.onPluginEnable(event)
    }

    @Test
    fun `an observed enable relinquishes ownership before a later administrative disable`() {
        prepare(true)
        enabled = true
        notifyEnabled(combatLog)
        enabled = false
        prepare(true)
        timers.single().action.run()
        assertEquals(0, enableCalls)
        assertTrue(timers.single().cancelled)
    }

    @Test
    fun `an unrelated enable cannot cancel a valid recovery`() {
        prepare(true)
        notifyEnabled(mock(Plugin::class.java))
        assertFalse(timers.single().cancelled)
        timers.single().action.run()
        assertEquals(1, enableCalls)
    }

    @Test
    fun `an unobservable disable cannot grant restoration rights`() {
        disable = { stateReadable = false }
        prepare(false)
        stateReadable = true
        enabled = false
        timers.single().action.run()
        assertEquals(0, enableCalls)
        assertTrue(timers.single().cancelled)
    }
}
