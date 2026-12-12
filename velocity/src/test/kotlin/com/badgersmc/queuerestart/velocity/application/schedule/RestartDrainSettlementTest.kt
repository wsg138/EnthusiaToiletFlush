package com.badgersmc.queuerestart.velocity.application.schedule

import com.badgersmc.queuerestart.common.protocol.CheckOutcome
import com.badgersmc.queuerestart.common.protocol.RestartMode
import com.badgersmc.queuerestart.common.schedule.BackendSchedule
import com.badgersmc.queuerestart.velocity.application.arm.PendingArmStore
import com.badgersmc.queuerestart.velocity.application.drain.DrainOrder
import com.badgersmc.queuerestart.velocity.application.drain.DrainPlanner
import com.badgersmc.queuerestart.velocity.application.drain.HubResolver
import com.badgersmc.queuerestart.velocity.application.drain.RejoinService
import com.badgersmc.queuerestart.velocity.application.gate.CheckGate
import com.badgersmc.queuerestart.velocity.application.ports.AudiencePort
import com.badgersmc.queuerestart.velocity.application.ports.CountdownConfig
import com.badgersmc.queuerestart.velocity.application.ports.DrainConfig
import com.badgersmc.queuerestart.velocity.application.ports.MessagingPort
import com.badgersmc.queuerestart.velocity.application.ports.ProxyPort
import com.badgersmc.queuerestart.velocity.application.ports.QueuePort
import com.badgersmc.queuerestart.velocity.application.ports.QueueRestartConfig
import com.badgersmc.queuerestart.velocity.application.ports.RejoinConfig
import com.badgersmc.queuerestart.velocity.application.ports.SoundCue
import com.badgersmc.queuerestart.velocity.domain.cohort.Cohort
import com.badgersmc.queuerestart.velocity.domain.cohort.CohortMember
import com.badgersmc.queuerestart.velocity.domain.id.PlayerId
import com.badgersmc.queuerestart.velocity.domain.id.ServerId
import com.badgersmc.queuerestart.velocity.domain.rank.RankLadder
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage

class RestartDrainSettlementTest {
    private val survival = ServerId("survival")
    private val hub = ServerId("lobby")
    private val player = PlayerId(UUID.nameUUIDFromBytes("player".toByteArray()))

    @Test
    fun `the first transfer leaves time for the zero-second notice`() {
        val proxy = SettlementProxy(player, hub)
        val fixture = fixture(proxy, SettlementAudience(proxy))
        val now = Instant.EPOCH
        fixture.registry.get(survival).arm(cohort(), durationSeconds = 5)
        fixture.orchestrator.tick(now)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(now.plusSeconds(4))
        assertThat(proxy.transfers).isZero()
        fixture.orchestrator.tick(now.plusSeconds(5))
        assertThat(proxy.transfers).isZero()
        fixture.orchestrator.tick(now.plusSeconds(6))
        assertThat(proxy.transfers).isEqualTo(1)
    }

    @Test
    fun `drain waits for an in-flight transfer and aborts if it fails`() {
        val proxy = SettlementProxy(player, hub)
        val transfer = CompletableFuture<Boolean>()
        proxy.transferResult = transfer
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience)
        val t0 = Instant.parse("2026-01-01T00:00:00Z")

        fixture.registry.get(survival).arm(cohort(), durationSeconds = 10)
        fixture.orchestrator.tick(t0)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(t0.plusSeconds(10))

        fixture.orchestrator.tick(t0.plusSeconds(12))
        assertThat(audience.disconnects).isEmpty()
        assertThat(fixture.dispatches[0]).isZero()

        transfer.complete(false)
        fixture.orchestrator.tick(t0.plusSeconds(13))

        fixture.orchestrator.tick(t0.plusSeconds(14))
        assertThat(audience.disconnects).isEmpty()
        assertThat(fixture.dispatches[0]).isZero()
        assertThat(fixture.registry.get(survival).state.name).isEqualTo("IDLE")
    }

    @Test
    fun `empty source waits for in flight transfer result before restart`() {
        val proxy = SettlementProxy(player, hub)
        val transfer = CompletableFuture<Boolean>()
        proxy.transferResult = transfer
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience)
        val t0 = Instant.parse("2026-01-01T00:00:00Z")

        fixture.registry.get(survival).arm(cohort(), durationSeconds = 10)
        fixture.orchestrator.tick(t0)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(t0.plusSeconds(10))

        fixture.orchestrator.tick(t0.plusSeconds(11))
        proxy.playersOnTarget.clear()
        assertThat(fixture.dispatches[0]).isZero()

        transfer.complete(true)
        fixture.orchestrator.tick(t0.plusSeconds(12))
        assertThat(fixture.dispatches[0]).isEqualTo(1)
        assertThat(fixture.pending.peekDelivery(survival, t0.plusSeconds(12))).isNotNull
        assertThat(fixture.messaging.directRestarts).isZero()
    }

    @Test
    fun `failed transfer aborts even when the player independently leaves the source`() {
        val proxy = SettlementProxy(player, hub)
        val transfer = CompletableFuture<Boolean>()
        proxy.transferResult = transfer
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience)
        val t0 = Instant.EPOCH
        fixture.registry.get(survival).arm(cohort(), durationSeconds = 10)
        fixture.orchestrator.tick(t0)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(t0.plusSeconds(10))
        fixture.orchestrator.tick(t0.plusSeconds(11))
        assertThat(proxy.transfers).isEqualTo(1)

        proxy.playersOnTarget.clear()
        fixture.orchestrator.tick(t0.plusSeconds(12))
        assertThat(fixture.registry.get(survival).state.name).isEqualTo("DRAINING")
        assertThat(fixture.dispatches[0]).isZero()

        transfer.complete(false)
        fixture.orchestrator.tick(t0.plusSeconds(13))
        assertThat(fixture.registry.get(survival).state.name).isEqualTo("IDLE")
        assertThat(fixture.dispatches[0]).isZero()
        assertThat(fixture.pending.peekDelivery(survival, t0.plusSeconds(13))).isNull()
        assertThat(fixture.messaging.directRestarts).isZero()
        assertThat(audience.disconnects).isEmpty()
    }

    @Test
    fun `a player who leaves while still queued requires no transfer`() {
        val proxy = SettlementProxy(player, hub)
        val fixture = fixture(proxy, SettlementAudience(proxy))
        val t0 = Instant.EPOCH
        fixture.registry.get(survival).arm(cohort(), durationSeconds = 10)
        fixture.orchestrator.tick(t0)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(t0.plusSeconds(10))

        proxy.playersOnTarget.clear()
        fixture.orchestrator.tick(t0.plusSeconds(11))
        assertThat(proxy.transfers).isZero()
        assertThat(fixture.dispatches[0]).isEqualTo(1)
        assertThat(fixture.pending.peekDelivery(survival, t0.plusSeconds(11))).isNotNull()
    }


    @Test
    fun `transfer waits for authenticated combat protection readiness after the title`() {
        val proxy = SettlementProxy(player, hub)
        val preparation = CompletableFuture<Boolean>()
        val fixture = fixture(proxy, SettlementAudience(proxy), preparation)
        val now = Instant.EPOCH
        fixture.registry.get(survival).arm(cohort(), durationSeconds = 5)
        fixture.orchestrator.tick(now)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(now.plusSeconds(5))
        fixture.orchestrator.tick(now.plusSeconds(6))
        assertThat(proxy.transfers).isZero()
        preparation.complete(true)
        fixture.orchestrator.tick(now.plusSeconds(7))
        assertThat(proxy.transfers).isEqualTo(1)
    }

    @Test
    fun `missing readiness aborts without transfer disconnect or shutdown`() {
        val proxy = SettlementProxy(player, hub)
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience, CompletableFuture())
        val now = Instant.EPOCH
        fixture.registry.get(survival).arm(cohort(), durationSeconds = 5)
        fixture.orchestrator.tick(now)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(now.plusSeconds(5))
        fixture.orchestrator.tick(now.plusSeconds(10))
        assertThat(proxy.transfers).isZero()
        assertThat(audience.disconnects).isEmpty()
        assertThat(fixture.pending.peekDelivery(survival, now.plusSeconds(10))).isNull()
        assertThat(fixture.registry.get(survival).state.name).isEqualTo("IDLE")
    }

    @Test
    fun `synchronous preparation exception never permits a transfer or restart on the next tick`() {
        val proxy = SettlementProxy(player, hub)
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience, prepare = { error("preparation unavailable") })
        armAndReachZero(fixture)
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(6))
        assertThat(proxy.transfers).isZero()
        assertNoShutdown(fixture, audience)
    }

    @Test
    fun `synchronous transfer exception is a failed attempt even if source empties`() {
        val proxy = SettlementProxy(player, hub).apply { throwOnTransfer = true }
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience)
        armAndReachZero(fixture)
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(6))
        proxy.playersOnTarget.clear()
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(8))
        assertThat(proxy.transfers).isEqualTo(1)
        assertNoShutdown(fixture, audience)
    }

    @Test
    fun `known failed handoff stops later batches instead of moving more players`() {
        val proxy = SettlementProxy(player, hub)
        proxy.playersOnTarget += PlayerId(UUID.randomUUID())
        val first = CompletableFuture<Boolean>()
        proxy.transferResult = first
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience, batchSize = 1)
        armAndReachZero(fixture)
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(6))
        assertThat(proxy.transfers).isOne()
        first.completeExceptionally(IllegalStateException("handoff canceled"))
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(9))
        assertThat(proxy.transfers).isOne()
        assertNoShutdown(fixture, audience)
    }

    @Test
    fun `immediate refusal ends the batch even when players remain`() {
        val proxy = SettlementProxy(player, hub)
        proxy.playersOnTarget += PlayerId(UUID.randomUUID())
        proxy.transferResult = CompletableFuture.completedFuture(false)
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience)
        armAndReachZero(fixture)
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(6))
        assertThat(proxy.transfers).isOne()
        assertNoShutdown(fixture, audience)
    }

    @Test
    fun `a cancelled transfer records only aggregate timing before player notification`() {
        val proxy = SettlementProxy(player, hub)
        val response = CompletableFuture<Boolean>()
        proxy.transferResult = response
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience)
        armAndReachZero(fixture)
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(6))
        response.cancel(false)
        var notified = false
        audience.onCancel = {
            assertThat(fixture.aborts).containsExactly("a hub transfer failed (attempts: 1, drain elapsed: 7000ms)")
            notified = true
        }
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(12))
        assertThat(notified).isTrue()
        assertNoShutdown(fixture, audience)
    }

    @Test
    fun `a negative preparation result cannot start transfers`() {
        val proxy = SettlementProxy(player, hub)
        val audience = SettlementAudience(proxy)
        val fixture = fixture(proxy, audience, CompletableFuture.completedFuture(false))
        armAndReachZero(fixture)
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(6))
        assertThat(proxy.transfers).isZero()
        assertNoShutdown(fixture, audience)
    }

    private fun armAndReachZero(fixture: Fixture) {
        fixture.registry.get(survival).arm(cohort(), durationSeconds = 5)
        fixture.orchestrator.tick(Instant.EPOCH)
        assertThat(fixture.orchestrator.prepareRestartHandoff(survival, fixture.baseline)).isTrue()
        fixture.orchestrator.tick(Instant.EPOCH.plusSeconds(5))
    }

    private fun assertNoShutdown(fixture: Fixture, audience: SettlementAudience) {
        assertThat(fixture.registry.get(survival).state.name).isEqualTo("IDLE")
        assertThat(fixture.dispatches[0]).isZero()
        assertThat(fixture.messaging.directRestarts).isZero()
        assertThat(fixture.pending.peekDelivery(survival, Instant.EPOCH.plusSeconds(10))).isNull()
        assertThat(audience.disconnects).isEmpty()
        assertThat(fixture.aborts).hasSize(1)
    }

    private fun fixture(
        proxy: SettlementProxy,
        audience: SettlementAudience,
        preparation: CompletableFuture<Boolean> = CompletableFuture.completedFuture(true),
        prepare: () -> CompletableFuture<Boolean> = { preparation },
        batchSize: Int = 10,
    ): Fixture {
        val registry = CoordinatorRegistry()
        val messaging = SettlementMessaging()
        val pending = PendingArmStore()
        val dispatches = intArrayOf(0)
        val aborts = mutableListOf<String>()
        val cfg = QueueRestartConfig(
            hubServer = hub,
            fallbackHubs = emptyList(),
            drain = DrainConfig(batchSize, 40, 0, 120, DrainOrder.PRIORITY_ASC),
            rejoin = RejoinConfig(true, true, true, 60, true, 3),
            countdown = CountdownConfig(listOf(10, 5, 1), "warn", "now", "cancel"),
            sounds = emptyMap(),
            rankLadder = emptyMap(),
            rankDefault = 0,
        )
        val gate = CheckGate(timeoutSeconds = 60, releaseOnTimeout = true)
        val rejoin = RejoinService(proxy, SettlementQueue(), RankLadder(emptyMap(), 0), gate)
        val baseline = UUID.randomUUID()
        val orchestrator = RestartOrchestrator(
            registry = registry,
            proxy = proxy,
            messaging = messaging,
            audience = audience,
            broadcaster = CountdownBroadcaster(
                audience = audience,
                messageTemplate = cfg.countdown.message,
                t0Template = cfg.countdown.messageT0,
                soundResolver = { null },
            ),
            planner = DrainPlanner(),
            hubResolver = HubResolver(proxy),
            rejoin = rejoin,
            gate = gate,
            rankLadder = RankLadder(emptyMap(), 0),
            configSupplier = { cfg },
            pendingArmStore = pending,
            companionIdentity = { baseline },
            prepareDrain = { _, _ -> prepare() },
            onDrainAborted = { _, reason -> aborts += reason },
            onRestartDispatchCommitted = { _, _, _ ->
                dispatches[0]++
                true
            },
        )
        orchestrator.start()
        return Fixture(orchestrator, registry, messaging, pending, baseline, dispatches, aborts)
    }

    private fun cohort() = Cohort(setOf(CohortMember(player)))

    private data class Fixture(
        val orchestrator: RestartOrchestrator,
        val registry: CoordinatorRegistry,
        val messaging: SettlementMessaging,
        val pending: PendingArmStore,
        val baseline: UUID,
        val dispatches: IntArray,
        val aborts: List<String>,
    )

    private class SettlementProxy(player: PlayerId, private val hub: ServerId) : ProxyPort {
        val playersOnTarget = mutableSetOf(player)
        var transfers = 0
        var throwOnTransfer = false
        var transferResult: CompletionStage<Boolean> = CompletableFuture.completedFuture(true)

        override fun isOnline(playerId: PlayerId) = true
        override fun permissionsOf(playerId: PlayerId): Set<String> = emptySet()
        override fun isReachable(serverId: ServerId) = serverId == hub
        override fun playersOn(serverId: ServerId): Set<PlayerId> = playersOnTarget.toSet()
        override fun transferPlayer(playerId: PlayerId, target: ServerId) = Unit
        override fun transferPlayerAwaitable(playerId: PlayerId, target: ServerId): CompletionStage<Boolean> {
            transfers++
            if (throwOnTransfer) error("connection request rejected")
            return transferResult
        }
        override fun registeredServerIds(): Set<ServerId> = setOf(hub)
        override fun pingForSchedule(serverId: ServerId): BackendSchedule? = null
    }

    private class SettlementAudience(private val proxy: SettlementProxy) : AudiencePort {
        val disconnects = mutableListOf<PlayerId>()
        val disconnectResult = CompletableFuture<Boolean>()
        var holdDisconnectOpen = false

        var onCancel: () -> Unit = {}

        override fun broadcast(target: ServerId, miniMessage: String, placeholders: Map<String, String>) {
            if (miniMessage == "cancel") onCancel()
        }
        override fun showTitle(target: ServerId, title: String, subtitle: String, placeholders: Map<String, String>) = Unit
        override fun disconnect(playerId: PlayerId, miniMessage: String, placeholders: Map<String, String>) {
            disconnects += playerId
            proxy.playersOnTarget.remove(playerId)
        }
        override fun disconnectAndAwait(
            playerId: PlayerId,
            miniMessage: String,
            placeholders: Map<String, String>,
        ): CompletionStage<Boolean> {
            disconnects += playerId
            if (!holdDisconnectOpen) {
                proxy.playersOnTarget.remove(playerId)
                return CompletableFuture.completedFuture(true)
            }
            return disconnectResult
        }
        override fun playSound(target: ServerId, cue: SoundCue) = Unit
    }

    private class SettlementMessaging : MessagingPort {
        var directRestarts = 0
        override fun sendDrainRequest(target: ServerId) = Unit
        override fun sendRestartNow(
            target: ServerId,
            deliveryId: UUID,
            mode: RestartMode,
            argument: String,
            delaySeconds: Int,
        ) {
            directRestarts++
        }
        override fun sendRestartCancel(target: ServerId, deliveryId: UUID) = Unit
        override fun onDrainAck(handler: (ServerId, Int) -> Unit) = Unit
        override fun onCheckHacksResult(handler: (ServerId, PlayerId, CheckOutcome) -> Unit) = Unit
    }

    private class SettlementQueue : QueuePort {
        override fun enqueue(serverId: ServerId, playerId: PlayerId, weight: Int) = Unit
        override fun remove(playerId: PlayerId) = Unit
    }
}
