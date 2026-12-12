package com.badgersmc.queuerestart.velocity.infrastructure.velocity

import com.badgersmc.queuerestart.velocity.application.ports.SoundCue
import com.badgersmc.queuerestart.velocity.domain.id.ServerId
import com.badgersmc.queuerestart.velocity.infrastructure.audience.AdventureAudienceAdapter
import com.velocitypowered.api.proxy.Player
import com.velocitypowered.api.proxy.ProxyServer
import com.velocitypowered.api.proxy.ServerConnection
import com.velocitypowered.api.proxy.server.ServerInfo
import net.kyori.adventure.sound.Sound
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.net.InetSocketAddress
import java.util.Optional

class VelocityRestartSoundTest {
    private val cue = SoundCue("minecraft:entity.player.levelup", 0.55f, 2.0f)

    @Test
    fun `backend countdown sends a self-emitted cue only to the target server`() {
        val smp = Listener("smp")
        val hub = Listener("hub")
        AdventureAudienceAdapter(proxy(smp.player, hub.player)).playSound(ServerId("smp"), cue)
        smp.assertHeard(cue)
        assertEquals(emptyList<Sound>(), hub.sounds)
    }

    @Test
    fun `network countdown sends a self-emitted cue to every connected player`() {
        val smp = Listener("smp")
        val hub = Listener("hub")
        VelocityNetworkControl(proxy(smp.player, hub.player)).playSound(cue)
        smp.assertHeard(cue)
        hub.assertHeard(cue)
    }

    private class Listener(server: String) {
        val sounds = mutableListOf<Sound>()
        private val connection = stub<ServerConnection> { method, _ ->
            check(method == "getServerInfo")
            ServerInfo(server, InetSocketAddress.createUnresolved("localhost", 25565))
        }
        val player = stub<Player> { method, args ->
            when (method) {
                "getCurrentServer" -> Optional.of(connection)
                "playSound" -> {
                    // The real Velocity one-argument overload silently discards the sound.
                    if (args.size == 2) {
                        assertSame(Sound.Emitter.self(), args[1])
                        sounds += args[0] as Sound
                    }
                    null
                }
                else -> error("Unexpected Player method: $method")
            }
        }

        fun assertHeard(cue: SoundCue) {
            val sound = sounds.single()
            assertEquals(cue.key, sound.name().asString())
            assertEquals(Sound.Source.MASTER, sound.source())
            assertEquals(cue.volume, sound.volume())
            assertEquals(cue.pitch, sound.pitch())
        }
    }

    private fun proxy(vararg players: Player) = stub<ProxyServer> { method, _ ->
        check(method == "getAllPlayers")
        players.toList()
    }

    private companion object {
        inline fun <reified T> stub(crossinline invoke: (String, Array<out Any?>) -> Any?): T =
            Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args ->
                invoke(method.name, args ?: emptyArray())
            } as T
    }
}
