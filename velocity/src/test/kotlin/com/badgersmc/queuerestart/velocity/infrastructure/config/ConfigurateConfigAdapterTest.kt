package com.badgersmc.queuerestart.velocity.infrastructure.config

import com.badgersmc.queuerestart.velocity.application.drain.DrainOrder
import com.badgersmc.queuerestart.velocity.application.ports.SoundCue
import com.badgersmc.queuerestart.velocity.application.schedule.CountdownSoundPolicy
import com.badgersmc.queuerestart.velocity.domain.id.ServerId
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path

/**
 * REQ-006 + impl §8.
 *
 * Covers:
 *  - canonical sample loads to a fully populated [QueueRestartConfig]
 *  - sound volume > 1.0 rejected with a clear error
 *  - sound volume > 0.8 (but ≤ 1.0) emits a warning via the supplied logger
 *  - malformed YAML rejected
 */
class ConfigurateConfigAdapterTest {

    private val canonical = """
        hub-server: lobby
        fallback-hubs: [lobby2, lobby3]
        drain:
          batch-size: 10
          batch-interval-ticks: 40
          drain-lead-seconds: 30
          force-drain-timeout-seconds: 120
          drain-order: priority-asc
        rejoin:
          enabled: true
          enqueue-on-server-up: true
          release-on-checkhacks-cleared: true
          check-gate-timeout-seconds: 60
          release-on-timeout: true
          ping-poll-seconds: 3
        rank-ladder:
          group.owner: 1000
          group.vip: 100
          default: 0
        countdown:
          marks-seconds: [60, 30, 10, 5, 1]
          message: "<gold>warning"
          message-t0: "<red>now"
          cancel-message: "<green>cancelled"
        restricted-backends:
          TEST: enthusia.access.test
          BUILD: enthusia.access.build
        access-messages:
          backend-restarting: "<red><server> restart"
          backend-restricted: "<red><server> restricted"
          backend-whitelisted: "<yellow><server> whitelist"
          drain-disconnect: "<red><server> disconnected"
          network-maintenance: "<red>network maintenance"
        sounds:
          warn:  { key: minecraft:block.note_block.bell, volume: 0.4, pitch: 1.0 }
          tick:  { key: minecraft:ui.button.click,       volume: 0.7, pitch: 1.0 }
        control-security:
          secret: 0123456789abcdef0123456789abcdef
          heartbeat-timeout-seconds: 20
          maximum-clock-skew-seconds: 45
          backend-execution-timeout-seconds: 600
        schedules:
          nightly:
            server: survival
            cron: "0 4 * * *"
            warn-minutes: 20
        network-restart:
          enabled: true
          executor: DRY_RUN
          panel-url: https://panel.example.com
          api-key: ${'$'}{PTERODACTYL_API_KEY}
          proxy-server-id: proxy1234
          servers:
            lobby: lobby1234
            survival: survival1234
          full-network:
            members: [lobby, survival]
            hub-servers: [lobby]
          announcement-points-seconds: [7200, 3600, 60, 10]
        automatic-schedules:
          nightly:
            enabled: true
            type: SERVER
            targets: [survival]
            time: "00:00"
            days: [MONDAY]
            warning-window: 2h
            timezone: America/Indiana/Indianapolis
            reason: Nightly restart
            silent: false
    """.trimIndent()

    private fun yaml(@TempDir dir: Path, content: String): Path {
        val file = dir.resolve("config.yml")
        Files.writeString(file, content)
        return file
    }

    @Test
    fun `canonical config loads fully`(@TempDir dir: Path) {
        val warnings = mutableListOf<String>()
        val cfg = ConfigurateConfigAdapter(yaml(dir, canonical), warner = warnings::add)
            .snapshot()

        assertThat(cfg.hubServer).isEqualTo(ServerId("lobby"))
        assertThat(cfg.fallbackHubs).containsExactly(ServerId("lobby2"), ServerId("lobby3"))
        assertThat(cfg.drain.batchSize).isEqualTo(10)
        assertThat(cfg.drain.drainLeadSeconds).isZero()
        assertThat(cfg.drain.drainOrder).isEqualTo(DrainOrder.PRIORITY_ASC)
        assertThat(cfg.rejoin.checkGateTimeoutSeconds).isEqualTo(60)
        assertThat(cfg.countdown.marksSeconds).containsExactly(60, 30, 10, 5, 1)
        assertThat(cfg.accessMessages.backendRestarting).contains("<server>").contains("restart")
        assertThat(cfg.accessMessages.backendRestricted).contains("restricted")
        assertThat(cfg.restrictedBackends[ServerId("TEST")]).isEqualTo("enthusia.access.test")
        assertThat(cfg.restrictedBackends[ServerId("BUILD")]).isEqualTo("enthusia.access.build")
        assertThat(cfg.accessMessages.backendWhitelisted).contains("whitelist")
        assertThat(cfg.sounds).containsKey("warn").containsKey("tick")
        assertThat(cfg.sounds["tick"]!!.volume).isEqualTo(0.7f)
        assertThat(cfg.rankLadder["group.owner"]).isEqualTo(1000)
        assertThat(cfg.rankDefault).isEqualTo(0)
        assertThat(cfg.networkRestart.members).containsExactly(ServerId("lobby"), ServerId("survival"))
        assertThat(cfg.schedules.single().name).isEqualTo("nightly")
    }

    @Test
    fun `bundled config uses the Enthusia countdown and restart title`(@TempDir dir: Path) {
        val bundled = requireNotNull(javaClass.getResource("/config.yml")).readText()
            .replace("${'$'}{QUEUE_RESTART_CONTROL_SECRET}", "0123456789abcdef0123456789abcdef")
        val cfg = ConfigurateConfigAdapter(yaml(dir, bundled), warner = {}).snapshot()
        val marks = cfg.countdown.marksSeconds.map(Int::toLong)
        val chime = SoundCue("minecraft:entity.player.levelup", 0.55f, 1.0f)
        val audibleMarks = marks.filter { CountdownSoundPolicy.resolve(cfg.sounds, it) == chime }

        assertThat(audibleMarks).containsExactly(600L, 300L, 60L, 30L, 5L, 4L, 3L, 2L, 1L)
        assertThat(CountdownSoundPolicy.resolve(cfg.sounds, 0)).isEqualTo(chime.copy(pitch = 2.0f))
        assertThat(cfg.countdown.message).contains("<#ffcf1f>✦ <bold>ENTHUSIA</bold></#ffcf1f>")
        assertThat(cfg.countdown.cancelMessage).contains("restart cancelled")
        assertThat(cfg.countdown.titleT0).contains("RESTARTING NOW")
        assertThat(cfg.countdown.subtitleT0).contains("Sending you to", "<hub>")
    }

    @Test
    fun `missing access messages use safe defaults`(@TempDir dir: Path) {
        val withoutMessages = canonical.replace(
            Regex("(?m)^access-messages:\n(?:  .+\n){5}"),
            "",
        )

        val cfg = ConfigurateConfigAdapter(yaml(dir, withoutMessages), warner = {}).snapshot()

        assertThat(cfg.accessMessages.backendRestarting).contains("<server>")
        assertThat(cfg.accessMessages.backendWhitelisted.lowercase()).contains("whitelist")
        assertThat(cfg.accessMessages.networkMaintenance).contains("Network restart")
    }

    @Test
    fun `volume above 1_0 is rejected (REQ-006)`(@TempDir dir: Path) {
        val bad = canonical.replace("volume: 0.4", "volume: 1.5")
        assertThatThrownBy {
            ConfigurateConfigAdapter(yaml(dir, bad), warner = {}).snapshot()
        }.isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("volume")
    }

    @Test
    fun `volume above 0_8 emits a warning naming the offending key (REQ-006)`(@TempDir dir: Path) {
        val warned = canonical.replace("volume: 0.7", "volume: 0.95")
        val warnings = mutableListOf<String>()

        ConfigurateConfigAdapter(yaml(dir, warned), warner = warnings::add).snapshot()

        assertThat(warnings).anyMatch { it.contains("tick") && it.contains("0.95") }
    }

    @Test
    fun `volume at exactly 0_8 does not warn`(@TempDir dir: Path) {
        val edge = canonical.replace("volume: 0.7", "volume: 0.8")
        val warnings = mutableListOf<String>()

        ConfigurateConfigAdapter(yaml(dir, edge), warner = warnings::add).snapshot()

        assertThat(warnings).noneMatch { it.contains("tick") }
    }

    @Test
    fun `missing required field is rejected`(@TempDir dir: Path) {
        // valid YAML, but `hub-server` is missing — adapter must reject
        val incomplete = canonical.replace(Regex("(?m)^hub-server: lobby\n"), "")
        assertThatThrownBy {
            ConfigurateConfigAdapter(yaml(dir, incomplete), warner = {}).snapshot()
        }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `short control secret is rejected before services start`(@TempDir dir: Path) {
        val bad = canonical.replace(
            "secret: 0123456789abcdef0123456789abcdef",
            "secret: too-short",
        )
        assertThatThrownBy { ConfigurateConfigAdapter(yaml(dir, bad), warner = {}).snapshot() }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("control secret")
    }

    @Test
    fun `root message validation rejects NUL content`(@TempDir dir: Path) {
        val bad = canonical.replace("<gold>warning", "<gold>bad\u0000message")
        assertThatThrownBy { ConfigurateConfigAdapter(yaml(dir, bad), warner = {}).snapshot() }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("NUL")
    }

    @Test
    fun `reload reparses the file`(@TempDir dir: Path) {
        val file = yaml(dir, canonical)
        val adapter = ConfigurateConfigAdapter(file, warner = {})

        assertThat(adapter.snapshot().hubServer).isEqualTo(ServerId("lobby"))

        Files.writeString(file, canonical.replace("hub-server: lobby", "hub-server: hub2"))
        adapter.reload()

        assertThat(adapter.snapshot().hubServer).isEqualTo(ServerId("hub2"))
    }

    @Test
    fun `successful reload updates active countdown message and sound`(@TempDir dir: Path) {
        val file = yaml(dir, canonical)
        val adapter = ConfigurateConfigAdapter(file, warner = {})
        val audience = object : com.badgersmc.queuerestart.velocity.application.ports.AudiencePort {
            val messages = mutableListOf<String>()
            val titles = mutableListOf<Pair<String, String>>()
            val sounds = mutableListOf<com.badgersmc.queuerestart.velocity.application.ports.SoundCue>()
            override fun broadcast(
                target: ServerId,
                miniMessage: String,
                placeholders: Map<String, String>,
            ) { messages += miniMessage }
            override fun showTitle(target: ServerId, title: String, subtitle: String, placeholders: Map<String, String>) {
                titles += title to subtitle
            }
            override fun disconnect(
                playerId: com.badgersmc.queuerestart.velocity.domain.id.PlayerId,
                miniMessage: String,
                placeholders: Map<String, String>,
            ) = Unit
            override fun playSound(
                target: ServerId,
                cue: com.badgersmc.queuerestart.velocity.application.ports.SoundCue,
            ) { sounds += cue }
        }
        val broadcaster = com.badgersmc.queuerestart.velocity.application.schedule.CountdownBroadcaster(
            audience = audience,
            presentationSupplier = {
                val cfg = adapter.snapshot()
                com.badgersmc.queuerestart.velocity.application.schedule.CountdownPresentation(
                    cfg.countdown.message,
                    cfg.countdown.messageT0,
                    titleT0 = cfg.countdown.titleT0,
                    subtitleT0 = cfg.countdown.subtitleT0,
                ) { seconds ->
                    com.badgersmc.queuerestart.velocity.application.schedule.CountdownSoundPolicy.resolve(
                        cfg.sounds,
                        seconds.toLong(),
                    )
                }
            },
        )
        val target = ServerId("survival")
        val schedule = com.badgersmc.queuerestart.velocity.domain.countdown.CountdownSchedule(listOf(10, 5))
        broadcaster.register(target, schedule, ServerId("lobby"), startingSeconds = 11)
        broadcaster.tick(target, 10)

        Files.writeString(
            file,
            canonical
                .replace("message: \"<gold>warning\"", "message: \"<aqua>reloaded\"")
                .replace(
                    "message: \"<aqua>reloaded\"",
                    "message: \"<aqua>reloaded\"\n  title-t0: \"Restarting now\"\n  subtitle-t0: \"Sending you to <hub>\"",
                )
                .replace("key: minecraft:ui.button.click", "key: minecraft:block.note_block.pling"),
        )
        adapter.reload()
        broadcaster.tick(target, 5)
        broadcaster.tick(target, 0)

        assertThat(audience.messages).containsExactly("<gold>warning", "<aqua>reloaded")
        assertThat(audience.titles).containsExactly("Restarting now" to "Sending you to <hub>")
        assertThat(audience.sounds.map { it.key }).containsExactly("minecraft:ui.button.click", "minecraft:block.note_block.pling")
    }

    @Test
    fun `failed reload preserves last known good presentation`(@TempDir dir: Path) {
        val file = yaml(dir, canonical)
        val adapter = ConfigurateConfigAdapter(file, warner = {})
        Files.writeString(file, canonical.replace("volume: 0.7", "volume: 2.0"))

        org.assertj.core.api.Assertions.assertThatThrownBy(adapter::reload)
            .isInstanceOf(IllegalArgumentException::class.java)

        assertThat(adapter.snapshot().countdown.message).isEqualTo("<gold>warning")
        assertThat(adapter.snapshot().sounds["tick"]!!.key).isEqualTo("minecraft:ui.button.click")
    }

}
