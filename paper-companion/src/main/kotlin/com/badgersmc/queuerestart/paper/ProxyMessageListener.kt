package com.badgersmc.queuerestart.paper

import com.badgersmc.queuerestart.common.protocol.CheckHacksResultMessage
import com.badgersmc.queuerestart.common.protocol.DrainAckMessage
import com.badgersmc.queuerestart.common.protocol.PrepareDrainMessage
import com.badgersmc.queuerestart.common.protocol.PrepareDrainResultMessage
import com.badgersmc.queuerestart.common.protocol.RestartCancelMessage
import com.badgersmc.queuerestart.common.protocol.RestartMode
import com.badgersmc.queuerestart.common.protocol.RestartNowMessage
import com.badgersmc.queuerestart.common.security.AuthenticatedMessageCodec
import com.badgersmc.queuerestart.common.security.ControlDirection
import org.bukkit.entity.Player
import org.bukkit.event.EventHandler
import org.bukkit.event.Listener
import org.bukkit.event.server.PluginEnableEvent
import org.bukkit.plugin.Plugin
import org.bukkit.plugin.messaging.PluginMessageListener
import org.bukkit.scheduler.BukkitTask
import java.util.concurrent.atomic.AtomicLong
import java.util.logging.Level

/** Authenticated proxy-to-backend control-channel endpoint. */
class ProxyMessageListener(
    private val plugin: Plugin,
    private val serverId: String,
    private val executor: RestartExecutor,
    private val codec: AuthenticatedMessageCodec,
) : PluginMessageListener, Listener {
    private val nextInvalidWarningAtMillis = AtomicLong(0)
    private class Restore(val target: Plugin, val task: BukkitTask)
    private var combatLogRestore: Restore? = null

    override fun onPluginMessageReceived(channel: String, player: Player, message: ByteArray) {
        if (channel != CHANNEL) return
        val frame = try {
            codec.decode(message, ControlDirection.PROXY_TO_BACKEND, serverId)
        } catch (error: IllegalArgumentException) {
            warnInvalidFrame(error.message ?: "invalid authenticated frame")
            return
        } catch (error: Exception) {
            warnInvalidFrame("decode failed: ${error.javaClass.simpleName}: ${error.message}")
            return
        }

        when (frame) {
            is PrepareDrainMessage -> plugin.server.scheduler.runTask(plugin, Runnable {
                val ready = prepareDrain(frame.restoreAfterSeconds)
                send(codec.encode(PrepareDrainResultMessage(frame.requestId, ready), ControlDirection.BACKEND_TO_PROXY, serverId))
            })
            is RestartNowMessage -> {
                if (frame.mode != RestartMode.SHUTDOWN) {
                    plugin.logger.warning(
                        "queue-restart: rejected authenticated non-SHUTDOWN restart mode ${frame.mode}",
                    )
                    return
                }
                try {
                    val accepted = executor.execute(
                        frame.deliveryId,
                        frame.mode,
                        frame.argument,
                        frame.delaySeconds,
                    )
                    plugin.logger.info(
                        if (accepted) {
                            "queue-restart: accepted RestartNow ${frame.deliveryId} (delaySeconds=${frame.delaySeconds})"
                        } else {
                            "queue-restart: ignored duplicate RestartNow ${frame.deliveryId}"
                        },
                    )
                } catch (error: Throwable) {
                    plugin.logger.log(Level.SEVERE, "queue-restart: RestartNow execution failed", error)
                }
            }
            is RestartCancelMessage -> {
                try {
                    val cancelled = executor.abort(frame.deliveryId)
                    plugin.logger.info(
                        if (cancelled) {
                            "queue-restart: accepted RestartCancel ${frame.deliveryId}; pending shutdown aborted"
                        } else {
                            "queue-restart: accepted RestartCancel ${frame.deliveryId}; no pending shutdown existed"
                        },
                    )
                } catch (error: Throwable) {
                    plugin.logger.log(Level.SEVERE, "queue-restart: RestartCancel handling failed", error)
                }
            }
            else -> Unit
        }
    }

    @EventHandler
    fun onPluginEnable(event: PluginEnableEvent) {
        // A subsequent administrative disable is not a continuation of our suspension.
        if (combatLogRestore?.target === event.plugin) cancelRestore()
    }

    private fun cancelRestore() {
        val stale = combatLogRestore ?: return
        combatLogRestore = null
        stale.task.cancel()
    }

    private fun prepareDrain(restoreAfterSeconds: Int): Boolean {
        return runCatching {
            val manager = plugin.server.pluginManager
            val combatLog = manager.getPlugin("CombatLogX")
            val enabled = combatLog?.isEnabled == true
            val previous = combatLogRestore
            if (previous != null && (previous.target !== combatLog || enabled || previous.task.isCancelled)) {
                cancelRestore()
            }
            if (combatLog == null || (!enabled && combatLogRestore == null)) return true

            // Arm recovery before disabling. Keep an existing suspension covered if scheduling fails.
            lateinit var restore: Restore
            val task = plugin.server.scheduler.runTaskLater(
                plugin, Runnable { restoreCombatLog(restore) }, restoreAfterSeconds * 20L,
            )
            if (task.isCancelled) return false
            restore = Restore(combatLog, task)
            val replaced = combatLogRestore
            combatLogRestore = restore
            replaced?.task?.cancel()
            var disabled = false
            try {
                // An exception after disabling must fail readiness but retain recovery.
                val attempt = runCatching { if (enabled) manager.disablePlugin(combatLog) }
                disabled = combatLogRestore === restore && !task.isCancelled &&
                    !combatLog.isEnabled && manager.getPlugin("CombatLogX") === combatLog
                attempt.getOrThrow()
            } finally {
                if (!disabled && combatLogRestore === restore) cancelRestore()
            }
            if (disabled) plugin.logger.info("queue-restart: CombatLogX disabled before hub transfer")
            disabled
        }.getOrElse {
            plugin.logger.log(Level.SEVERE, "queue-restart: CombatLogX drain preparation failed", it)
            false
        }
    }

    private fun restoreCombatLog(restore: Restore) {
        if (combatLogRestore !== restore) return
        combatLogRestore = null
        val manager = plugin.server.pluginManager
        val target = restore.target
        if (restore.task.isCancelled || manager.getPlugin("CombatLogX") !== target || target.isEnabled) return
        runCatching { manager.enablePlugin(target) }.onFailure {
            plugin.logger.log(Level.SEVERE, "queue-restart: CombatLogX failed to re-enable", it)
        }
        if (!target.isEnabled) plugin.logger.severe("queue-restart: CombatLogX remains disabled")
    }

    fun sendDrainAck(remainingPlayers: Int) {
        send(codec.encode(DrainAckMessage(remainingPlayers), ControlDirection.BACKEND_TO_PROXY, serverId))
    }

    fun sendCheckHacksResult(message: CheckHacksResultMessage) {
        send(codec.encode(message, ControlDirection.BACKEND_TO_PROXY, serverId))
    }

    private fun send(payload: ByteArray) {
        val carrier = plugin.server.onlinePlayers.firstOrNull()
        if (carrier == null) {
            plugin.logger.warning("queue-restart: cannot send plugin message; no online player is available")
            return
        }
        carrier.sendPluginMessage(plugin, CHANNEL, payload)
    }

    private fun warnInvalidFrame(reason: String) {
        val now = System.currentTimeMillis()
        val allowedAt = nextInvalidWarningAtMillis.get()
        if (now < allowedAt || !nextInvalidWarningAtMillis.compareAndSet(allowedAt, now + INVALID_WARNING_INTERVAL_MILLIS)) {
            return
        }
        plugin.logger.warning("queue-restart: rejected invalid control frame: $reason")
    }

    companion object {
        const val CHANNEL = "qrestart:v1"
        private const val INVALID_WARNING_INTERVAL_MILLIS = 30_000L
    }
}
