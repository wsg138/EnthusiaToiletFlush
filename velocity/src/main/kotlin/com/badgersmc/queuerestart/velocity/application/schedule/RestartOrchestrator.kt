package com.badgersmc.queuerestart.velocity.application.schedule

import com.badgersmc.queuerestart.common.protocol.RestartMode
import com.badgersmc.queuerestart.common.schedule.PendingArm
import com.badgersmc.queuerestart.velocity.application.arm.PendingArmStore
import com.badgersmc.queuerestart.velocity.application.drain.DrainCandidate
import com.badgersmc.queuerestart.velocity.application.drain.DrainPlanner
import com.badgersmc.queuerestart.velocity.application.drain.HubResolver
import com.badgersmc.queuerestart.velocity.application.drain.RejoinService
import com.badgersmc.queuerestart.velocity.application.gate.CheckGate
import com.badgersmc.queuerestart.velocity.application.ports.AudiencePort
import com.badgersmc.queuerestart.velocity.application.ports.MessagingPort
import com.badgersmc.queuerestart.velocity.application.ports.ProxyPort
import com.badgersmc.queuerestart.velocity.application.ports.QueueRestartConfig
import com.badgersmc.queuerestart.velocity.domain.coordinator.RestartState
import com.badgersmc.queuerestart.velocity.domain.countdown.CountdownSchedule
import com.badgersmc.queuerestart.velocity.domain.id.PlayerId
import com.badgersmc.queuerestart.velocity.domain.id.ServerId
import com.badgersmc.queuerestart.velocity.domain.rank.RankLadder
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap

/**
 * REQ-001, REQ-010, REQ-012, REQ-020, REQ-040.
 *
 * Drives every coordinator's state machine forward on each tick.
 * Owns the per-target ephemeral state needed to translate elapsed-time
 * to the right transitions:
 *  - countdownStartedAt — when ARMED→COUNTDOWN happened
 *  - drainStartedAt — when COUNTDOWN→DRAINING happened
 *  - drainBatches / nextBatchAt — pending drain dispatch queue + cadence
 *
 * The orchestrator does NOT arm coordinators itself — that's the
 * `SchedRestartCommandHandler`'s job. Once a coordinator is in
 * [RestartState.ARMED], the next tick promotes it to COUNTDOWN and the
 * cycle proceeds automatically.
 */
class RestartOrchestrator(
    private val registry: CoordinatorRegistry,
    private val proxy: ProxyPort,
    private val messaging: MessagingPort,
    private val audience: AudiencePort,
    private val broadcaster: CountdownBroadcaster,
    private val planner: DrainPlanner,
    private val hubResolver: HubResolver,
    private val rejoin: RejoinService,
    private val gate: CheckGate,
    private val rankLadder: RankLadder,
    private val configSupplier: () -> QueueRestartConfig,
    private val restartMode: RestartMode = RestartMode.SHUTDOWN,
    private val restartArg: String = "",
    private val pendingArmStore: PendingArmStore = PendingArmStore(),
    private val options: BackendRestartOptions = BackendRestartOptions(),
    private val companionIdentity: (ServerId) -> UUID? = { null },
    private val prepareDrain: (ServerId, Int) -> CompletableFuture<Boolean>,
    private val onDrainAborted: (ServerId, String) -> Unit = { _, _ -> },
    private val onRestartDispatchCommitted: (ServerId, UUID, Instant) -> Boolean = { _, _, _ -> true },
) {

    private data class TargetState(
        var countdownStartedAt: Instant? = null,
        var drainStartedAt: Instant? = null,
        var pendingBatches: ArrayDeque<List<PlayerId>> = ArrayDeque(),
        var nextBatchAt: Instant? = null,
        var preparation: CompletableFuture<Boolean>? = null,
        var titleShownAt: Instant? = null,
        val transferResults: MutableMap<PlayerId, CompletableFuture<Boolean>> = mutableMapOf(),
        var restartDeliveryId: UUID? = null,
        var preparedBaselineBootId: UUID? = null,
    )

    private val state = ConcurrentHashMap<ServerId, TargetState>()

    /** Wires the inbound subscriptions on [MessagingPort]. Call once. */
    fun start() {
        // REQ-040: route CheckHacks verdicts through the rejoin service
        // so a DETECTED player never reaches the queue. Routing directly
        // to gate.onResult (the prior wiring) updated gate state but
        // never blocked the enqueue path — dead-code anti-cheat bypass.
        messaging.onCheckHacksResult { source, player, outcome ->
            rejoin.onCheckHacksResult(source, player, outcome)
        }
    }

    /** Drive every coordinator forward. Caller supplies wall time. */
    @Synchronized
    fun tick(now: Instant) {
        val cfg = configSupplier()
        for ((target, coord) in registry.all()) {
            val s = state.getOrPut(target) { TargetState() }
            when (coord.state) {
                RestartState.ARMED -> tickArmed(target, coord.durationSeconds, cfg, s, now)
                RestartState.COUNTDOWN -> tickCountdown(target, coord.durationSeconds, cfg, s, now)
                RestartState.DRAINING -> tickDraining(target, cfg, s, now)
                else -> {} // RESTART_SENT/SERVER_DOWN/REJOIN_RELEASE handled by PingPoller
            }
        }
    }

    /** REQ-005. Direct legacy cancellation; inactive targets remain a no-op. */
    @Suppress("UNUSED_PARAMETER")
    @Synchronized
    fun cancel(target: ServerId, now: Instant = Instant.now()) {
        cancelInternal(
            target = target,
            silent = options.isSilent(target),
            announceWhenInactive = false,
        )
    }

    /**
     * Cancellation owner for persisted server plans. It also covers plans
     * cancelled before the ephemeral coordinator has been armed.
     */
    @Suppress("UNUSED_PARAMETER")
    @Synchronized
    fun cancelPlan(target: ServerId, silent: Boolean, now: Instant = Instant.now()) {
        cancelInternal(target, silent, announceWhenInactive = true)
    }

    private fun cancelInternal(
        target: ServerId,
        silent: Boolean,
        announceWhenInactive: Boolean,
    ) {
        val coord = registry.get(target)
        val active = coord.state == RestartState.ARMED || coord.state == RestartState.COUNTDOWN
        if (!active && !announceWhenInactive) return
        if (active) coord.cancel()
        broadcaster.cancel(target)
        if (!silent) {
            val cfg = configSupplier()
            audience.broadcast(target, cfg.countdown.cancelMessage, mapOf("server" to target.value))
        }
        options.clear(target)
        state.remove(target)
        // The backend is not armed before T-0. A cancellable plan therefore
        // has no shutdown task to revoke; clearing an unpublished local arm is
        // sufficient and avoids cancel/restart transport reordering races.
        pendingArmStore.clear(target)
    }

    private fun tickArmed(
        target: ServerId,
        durationSeconds: Int,
        cfg: QueueRestartConfig,
        s: TargetState,
        now: Instant,
    ) {
        val coord = registry.get(target)
        broadcaster.register(
            target,
            CountdownSchedule(cfg.countdown.marksSeconds),
            cfg.hubServer,
            options.isSilent(target),
            startingSeconds = durationSeconds,
        )
        s.countdownStartedAt = now
        coord.beginCountdown()
        // The backend is deliberately NOT armed here. The proxy owns the
        // countdown, starts draining at T-0, and only sends an immediate
        // shutdown after every transferable player has left the target.
        // This prevents players being moved to the hub tens of seconds
        // before the visible timer reaches zero.
        broadcaster.tick(target, durationSeconds)
        if (durationSeconds == 0) {
            coord.beginDrain()
            startDrain(target, cfg, s, now)
        }
    }

    private fun tickCountdown(
        target: ServerId,
        durationSeconds: Int,
        cfg: QueueRestartConfig,
        s: TargetState,
        now: Instant,
    ) {
        val coord = registry.get(target)
        val started = s.countdownStartedAt ?: return
        val elapsed = Duration.between(started, now).seconds.toInt()
        val remaining = (durationSeconds - elapsed).coerceAtLeast(0)
        broadcaster.tick(target, remaining)
        if (remaining == 0) {
            coord.beginDrain()
            startDrain(target, cfg, s, now)
        }
    }

    private fun startDrain(target: ServerId, cfg: QueueRestartConfig, s: TargetState, now: Instant) {
        s.drainStartedAt = now
        s.transferResults.clear()
        s.titleShownAt = now
        // Drain whoever's actually on the target right now. Cohort is the
        // arm-time roster (REQ-030) and only governs rejoin — using it for
        // drain would skip players who joined after arming.
        val candidates = proxy.playersOn(target).map { playerId ->
            val perms = proxy.permissionsOf(playerId)
            DrainCandidate(
                playerId = playerId,
                weight = rankLadder.resolve(perms),
                bypassDrain = "queuerestart.bypass.drain" in perms,
            )
        }
        val batches = planner.plan(candidates, cfg.drain.drainOrder, cfg.drain.batchSize)
        s.pendingBatches = ArrayDeque(batches)
        s.nextBatchAt = now.plusSeconds(1)
        if (candidates.isEmpty()) {
            sendRestart(target, s, now)
            return
        }
        val baseline = s.preparedBaselineBootId
        if (baseline == null || companionIdentity(target) != baseline) {
            abortDrain(target, "the authenticated backend is unavailable before drain")
            return
        }
        if (batches.sumOf { it.size } != candidates.size ||
            hubResolver.resolve(cfg.hubServer, cfg.fallbackHubs) == null
        ) {
            abortDrain(target, "a safe hub transfer is unavailable for one or more players")
            return
        }
        // Once preparation is required, an exception must never look like a skipped check.
        s.preparation = drainResult { prepareDrain(target, cfg.drain.forceDrainTimeoutSeconds + 30) }
    }

    private fun tickDraining(target: ServerId, cfg: QueueRestartConfig, s: TargetState, now: Instant) {
        val titleAt = s.titleShownAt ?: return
        val preparation = s.preparation
        if (preparation != null) {
            if (!preparation.isDone) {
                if (!now.isBefore(titleAt.plusSeconds(5))) {
                    abortDrain(target, "timed out confirming CombatLogX was disabled")
                }
                return
            }
            if (!preparation.getNow(false)) {
                abortDrain(target, "the backend did not confirm CombatLogX was disabled")
                return
            }
        }
        if (now.isBefore(titleAt.plusSeconds(1))) return

        val started = s.drainStartedAt ?: now
        val timedOut = Duration.between(started, now).seconds >= cfg.drain.forceDrainTimeoutSeconds
        if (preparation != null && companionIdentity(target) != s.preparedBaselineBootId) {
            abortDrain(target, "the authenticated backend changed during drain")
            return
        }
        // Do not move another batch after an earlier request has already failed.
        if (!timedOut && !s.hasRejectedTransfer()) dispatchDueBatches(target, cfg, s, now)

        val remaining = proxy.playersOn(target)
        // Read completion before success: a future that resolves during the scan
        // will be revisited next tick, never mistaken for an acknowledgement.
        val transfersComplete = s.transferResults.values.all { it.isDone }
        if (s.hasRejectedTransfer()) {
            val elapsed = Duration.between(started, now).toMillis().coerceAtLeast(0)
            abortDrain(target, "a hub transfer failed (attempts: ${s.transferResults.size}, drain elapsed: ${elapsed}ms)")
            return
        }
        if (remaining.isEmpty() && transfersComplete) {
            sendRestart(target, s, now)
            return
        }
        val transferSettled = s.pendingBatches.isEmpty() && transfersComplete &&
            s.nextBatchAt?.let { !now.isBefore(it) } == true
        if (transferSettled || timedOut) {
            abortDrain(target, "hub transfers did not settle safely")
        }
    }

    private fun abortDrain(target: ServerId, detail: String) {
        val silent = options.isSilent(target)
        resolveAfterManualReview(target)
        // Persist the failure before optional player messaging can throw.
        onDrainAborted(target, detail)
        if (!silent && proxy.playersOn(target).isNotEmpty()) {
            val cfg = configSupplier()
            audience.broadcast(target, cfg.countdown.cancelMessage, mapOf("server" to target.value))
        }
    }

    private fun TargetState.hasRejectedTransfer(): Boolean =
        transferResults.values.any { it.isDone && !it.getNow(false) }

    private fun dispatchDueBatches(target: ServerId, cfg: QueueRestartConfig, s: TargetState, now: Instant) {
        val intervalMillis = (cfg.drain.batchIntervalTicks * 50L) // 1 tick = 50ms
        while (s.pendingBatches.isNotEmpty() && (s.nextBatchAt == null || !now.isBefore(s.nextBatchAt))) {
            val batch = s.pendingBatches.removeFirst()
            val hub = hubResolver.resolve(cfg.hubServer, cfg.fallbackHubs)
            val stillOnSource = proxy.playersOn(target)
            for (pid in batch) {
                if (pid !in stillOnSource) continue
                val transfer = if (hub == null) {
                    CompletableFuture.completedFuture(false)
                } else {
                    drainResult { proxy.transferPlayerAwaitable(pid, hub).toCompletableFuture() }
                }
                s.transferResults[pid] = transfer
                if (transfer.isDone && !transfer.getNow(false)) return
            }
            s.nextBatchAt = now.plusMillis(intervalMillis)
        }
    }

    // Request creation can throw before returning a future. An exceptional, cancelled or
    // empty result is never an acknowledgement, even if the original server empties later.
    private inline fun drainResult(request: () -> CompletableFuture<Boolean>): CompletableFuture<Boolean> =
        try {
            request().handle { ok, failure -> failure == null && ok == true }
        } catch (failure: Exception) {
            if (failure is InterruptedException) Thread.currentThread().interrupt()
            CompletableFuture.completedFuture(false)
        }

    /** Persisted plan authority calls this before T-0 side effects are allowed. */
    @Synchronized
    fun prepareRestartHandoff(target: ServerId, baselineBootId: UUID): Boolean {
        val coordinator = registry.get(target)
        if (coordinator.state != RestartState.COUNTDOWN) return false
        val targetState = state.getOrPut(target) { TargetState() }
        targetState.preparedBaselineBootId = baselineBootId
        return true
    }

    private fun sendRestart(target: ServerId, targetState: TargetState, now: Instant) {
        val coordinator = registry.get(target)
        if (coordinator.state != RestartState.DRAINING) return
        val preparedBaseline = targetState.preparedBaselineBootId
            ?: throw IllegalStateException("restart handoff for ${target.value} was not durably prepared")

        if (targetState.restartDeliveryId == null) {
            // Durable plan reconciliation runs before this orchestrator each tick.
            // The identity can still become stale/change in the narrow interval
            // between those two calls. Never make a delivery executable for an
            // unverified JVM; the next durable tick owns abort/retry behavior.
            val currentIdentity = companionIdentity(target) ?: return
            if (currentIdentity != preparedBaseline) return

            // Commit the destructive boundary durably BEFORE exposing the arm
            // through PendingArmStore. A proxy crash before this callback is
            // therefore provably pre-delivery; a crash after it remains
            // intentionally fail-closed because Paper may already have polled.
            if (!onRestartDispatchCommitted(target, preparedBaseline, now)) return

            val deliveryId = pendingArmStore.put(
                target,
                mode = restartMode,
                argument = restartArg,
                delaySeconds = 0,
                expectedBootId = preparedBaseline,
                now = now,
            )
            targetState.restartDeliveryId = deliveryId
            // Managed T-0 restarts intentionally use only the authenticated
            // poll-back transport. It is player-independent, idempotent, and
            // bound to the exact prepared Paper boot UUID. The legacy direct
            // plugin-message path is not boot-bound and is therefore unsafe for
            // this lifecycle-critical dispatch.
        }

        coordinator.restartSent(preparedBaseline)
        state.remove(target)
    }

    /** Operator-only reset after manually verifying an uncertain backend state. */
    @Synchronized
    fun resolveAfterManualReview(target: ServerId): Boolean {
        val coordinator = registry.get(target)
        if (coordinator.state == RestartState.IDLE) return false
        coordinator.forceResetAfterReview()
        state.remove(target)
        options.clear(target)
        pendingArmStore.clear(target)
        broadcaster.cancel(target)
        return true
    }

    /** Called by PingPoller after coord.serverUp(). */
    @Synchronized
    fun finishRejoin(target: ServerId, nowSeconds: Long) {
        val coord = registry.get(target)
        if (coord.state != RestartState.REJOIN_RELEASE) return
        coord.cohort?.let { rejoin.enqueueRejoin(target, it, nowSeconds) }
        coord.releaseComplete()
    }
}
