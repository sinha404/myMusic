package com.github.mytv.music.playback

import android.os.SystemClock
import com.github.mytv.music.AppLog
import java.util.LinkedHashMap

/**
 * 播放起播与切歌毫秒级分段计时器。
 *
 * 记录从「点击 / 切歌触发 → 取流就绪（分步） → DRM 授权完成 → 首段音频到达 → 首帧出声」的
 * 单调时钟时间戳，统一输出到 [AppLog]（tag = `PlaybackPerf`，同时落 logcat 与应用内导出日志），
 * 方便真机诊断与自动化基准测试逐毫秒核验瓶颈去向。
 */
object PlaybackLatencyTracer {
    const val TAG = "PlaybackPerf"
    private const val MAX_ACTIVE_TRACES = 16
    private const val MAX_RECENT_SNAPSHOTS = 32

    enum class TriggerMode(val label: String) {
        ColdTap("cold_tap"),
        NextSwitch("next_switch"),
        PrevSwitch("prev_switch"),
        AutoAdvance("auto_advance"),
        QueueJump("queue_jump"),
    }

    enum class SegmentSource(val label: String) {
        RamPrebuffer("ram_prebuffer"),
        DiskCache("disk_cache"),
        Network("network"),
    }

    data class TraceSnapshot(
        val songKey: String,
        val mode: TriggerMode,
        val startedAtMs: Long,
        val resolveDoneMs: Long?,
        val resolvePath: String,
        val resolveCacheHit: Boolean,
        val resolveStages: Map<String, Long>,
        val drmStartedOffsetMs: Long?,
        val drmDoneOffsetMs: Long?,
        val drmHttpMs: Long?,
        val drmPreacquiredHit: Boolean,
        val drmSecurityLevel: String,
        val firstSegmentOffsetMs: Long?,
        val firstSegmentLatencyMs: Long?,
        val firstSegmentSource: SegmentSource?,
        val playerReadyOffsetMs: Long?,
        val firstAudioOffsetMs: Long?,
    ) {
        val totalMs: Long
            get() = firstAudioOffsetMs ?: playerReadyOffsetMs ?: drmDoneOffsetMs ?: resolveDoneMs ?: 0L

        fun formatSummary(): String = buildString {
            append('[').append(songKey).append("] ")
            append("mode=").append(mode.label)
            append(" total=").append(totalMs).append("ms")
            append(" | resolve=").append(resolveDoneMs?.let { "${it}ms" } ?: "-")
            val resolveTags = buildList {
                if (resolveCacheHit) add("cached")
                if (resolvePath.isNotBlank()) add(resolvePath)
                resolveStages.forEach { (stage, ms) -> add("$stage=${ms}ms") }
            }
            if (resolveTags.isNotEmpty()) append('(').append(resolveTags.joinToString(",")).append(')')

            if (drmStartedOffsetMs != null || drmDoneOffsetMs != null || drmPreacquiredHit) {
                append(" | drm=").append(drmDoneOffsetMs?.let { "${it}ms" } ?: "-")
                val drmTags = buildList {
                    if (drmPreacquiredHit) add("preacquired")
                    drmStartedOffsetMs?.let { if (it > 0L) add("start@${it}ms") }
                    drmHttpMs?.let { add("post=${it}ms") }
                    if (drmSecurityLevel.isNotBlank()) add(drmSecurityLevel)
                }
                if (drmTags.isNotEmpty()) append('(').append(drmTags.joinToString(",")).append(')')
            }

            if (firstSegmentOffsetMs != null || firstSegmentSource != null) {
                append(" | seg1=").append(firstSegmentLatencyMs?.let { "${it}ms" } ?: firstSegmentOffsetMs?.let { "${it}ms" } ?: "-")
                val segTags = buildList {
                    firstSegmentSource?.let { add(it.label) }
                    firstSegmentOffsetMs?.let { if (it > 0L) add("at@${it}ms") }
                }
                if (segTags.isNotEmpty()) append('(').append(segTags.joinToString(",")).append(')')
            }

            playerReadyOffsetMs?.let { append(" | ready=").append(it).append("ms") }
            firstAudioOffsetMs?.let { append(" | firstAudio=").append(it).append("ms") }
        }
    }

    private class MutableTrace(
        val songKey: String,
        val mode: TriggerMode,
        val startedAtMs: Long,
    ) {
        var resolveDoneMs: Long? = null
        var resolvePath: String = ""
        var resolveCacheHit: Boolean = false
        val resolveStages = LinkedHashMap<String, Long>()
        var drmStartedOffsetMs: Long? = null
        var drmDoneOffsetMs: Long? = null
        var drmHttpMs: Long? = null
        var drmPreacquiredHit: Boolean = false
        var drmSecurityLevel: String = ""
        var firstSegmentOffsetMs: Long? = null
        var firstSegmentLatencyMs: Long? = null
        var firstSegmentSource: SegmentSource? = null
        var playerReadyOffsetMs: Long? = null
        var firstAudioOffsetMs: Long? = null
        var logged: Boolean = false

        fun snapshot(): TraceSnapshot = TraceSnapshot(
            songKey = songKey,
            mode = mode,
            startedAtMs = startedAtMs,
            resolveDoneMs = resolveDoneMs,
            resolvePath = resolvePath,
            resolveCacheHit = resolveCacheHit,
            resolveStages = LinkedHashMap(resolveStages),
            drmStartedOffsetMs = drmStartedOffsetMs,
            drmDoneOffsetMs = drmDoneOffsetMs,
            drmHttpMs = drmHttpMs,
            drmPreacquiredHit = drmPreacquiredHit,
            drmSecurityLevel = drmSecurityLevel,
            firstSegmentOffsetMs = firstSegmentOffsetMs,
            firstSegmentLatencyMs = firstSegmentLatencyMs,
            firstSegmentSource = firstSegmentSource,
            playerReadyOffsetMs = playerReadyOffsetMs,
            firstAudioOffsetMs = firstAudioOffsetMs,
        )
    }

    @Volatile
    private var clock: () -> Long = {
        runCatching { SystemClock.elapsedRealtime() }.getOrElse { System.currentTimeMillis() }
    }

    private val lock = Any()
    private val active = object : LinkedHashMap<String, MutableTrace>(MAX_ACTIVE_TRACES, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, MutableTrace>?): Boolean =
            size > MAX_ACTIVE_TRACES
    }
    private val recent = ArrayDeque<TraceSnapshot>(MAX_RECENT_SNAPSHOTS)

    /** 当前正在追踪的最新曲目键，用于仅携带底层 CDN URI（不带 songKey）的数据源归因。 */
    @Volatile
    private var currentSongKey: String = ""

    fun begin(songKey: String, mode: TriggerMode) {
        if (songKey.isBlank()) return
        val now = clock()
        synchronized(lock) {
            active[songKey] = MutableTrace(songKey, mode, now)
            currentSongKey = songKey
        }
    }

    /** 多源聚合换源后实际命中的曲目键与初始锚点不同时，迁移在途追踪键以保持分段计时完整。 */
    fun rebindKey(oldKey: String, newKey: String) {
        if (oldKey.isBlank() || newKey.isBlank() || oldKey == newKey) return
        synchronized(lock) {
            val existing = active.remove(oldKey) ?: return
            val rebound = MutableTrace(newKey, existing.mode, existing.startedAtMs).apply {
                resolveDoneMs = existing.resolveDoneMs
                resolvePath = existing.resolvePath
                resolveCacheHit = existing.resolveCacheHit
                resolveStages.putAll(existing.resolveStages)
                drmStartedOffsetMs = existing.drmStartedOffsetMs
                drmDoneOffsetMs = existing.drmDoneOffsetMs
                drmHttpMs = existing.drmHttpMs
                drmPreacquiredHit = existing.drmPreacquiredHit
                drmSecurityLevel = existing.drmSecurityLevel
                firstSegmentOffsetMs = existing.firstSegmentOffsetMs
                firstSegmentLatencyMs = existing.firstSegmentLatencyMs
                firstSegmentSource = existing.firstSegmentSource
                playerReadyOffsetMs = existing.playerReadyOffsetMs
                firstAudioOffsetMs = existing.firstAudioOffsetMs
                logged = existing.logged
            }
            active[newKey] = rebound
            if (currentSongKey == oldKey) currentSongKey = newKey
        }
    }

    fun markResolveStage(songKey: String, stage: String, durationMs: Long) {
        if (songKey.isBlank() || stage.isBlank()) return
        synchronized(lock) {
            active[songKey]?.resolveStages?.put(stage, durationMs.coerceAtLeast(0L))
        }
    }

    fun markResolveDone(songKey: String, path: String, cacheHit: Boolean = false) {
        if (songKey.isBlank()) return
        val now = clock()
        synchronized(lock) {
            val trace = active[songKey] ?: return
            if (trace.resolveDoneMs == null) {
                trace.resolveDoneMs = (now - trace.startedAtMs).coerceAtLeast(0L)
            }
            if (path.isNotBlank()) trace.resolvePath = path
            trace.resolveCacheHit = trace.resolveCacheHit || cacheHit
        }
    }

    fun markDrmStart(adamId: String, preacquiredHit: Boolean = false) {
        val key = appleKey(adamId)
        val now = clock()
        synchronized(lock) {
            val trace = active[key] ?: return
            if (trace.drmStartedOffsetMs == null) {
                trace.drmStartedOffsetMs = (now - trace.startedAtMs).coerceAtLeast(0L)
            }
            if (preacquiredHit) trace.drmPreacquiredHit = true
        }
    }

    fun markDrmHttpDone(adamId: String, httpMs: Long, securityLevel: String = "") {
        val key = appleKey(adamId)
        val now = clock()
        synchronized(lock) {
            val trace = active[key] ?: return
            val elapsed = (now - trace.startedAtMs).coerceAtLeast(0L)
            if (trace.drmDoneOffsetMs == null) trace.drmDoneOffsetMs = elapsed
            if (trace.drmHttpMs == null) trace.drmHttpMs = httpMs.coerceAtLeast(0L)
            if (securityLevel.isNotBlank()) trace.drmSecurityLevel = securityLevel
        }
    }

    fun markDrmReady(adamId: String, preacquiredHit: Boolean, securityLevel: String = "") {
        val key = appleKey(adamId)
        val now = clock()
        synchronized(lock) {
            val trace = active[key] ?: return
            val elapsed = (now - trace.startedAtMs).coerceAtLeast(0L)
            if (trace.drmDoneOffsetMs == null) trace.drmDoneOffsetMs = elapsed
            if (preacquiredHit) trace.drmPreacquiredHit = true
            if (securityLevel.isNotBlank()) trace.drmSecurityLevel = securityLevel
        }
    }

    fun markFirstSegment(songKey: String?, source: SegmentSource, latencyMs: Long) {
        val key = songKey?.takeIf { it.isNotBlank() } ?: currentSongKey
        if (key.isBlank()) return
        val now = clock()
        synchronized(lock) {
            val trace = active[key] ?: return
            if (trace.firstSegmentOffsetMs == null) {
                trace.firstSegmentOffsetMs = (now - trace.startedAtMs).coerceAtLeast(0L)
                trace.firstSegmentLatencyMs = latencyMs.coerceAtLeast(0L)
                trace.firstSegmentSource = source
            }
        }
    }

    fun markPlayerReady(songKey: String) {
        if (songKey.isBlank()) return
        val now = clock()
        synchronized(lock) {
            val trace = active[songKey] ?: return
            if (trace.playerReadyOffsetMs == null) {
                trace.playerReadyOffsetMs = (now - trace.startedAtMs).coerceAtLeast(0L)
            }
        }
    }

    fun markFirstAudioFrame(songKey: String): TraceSnapshot? {
        if (songKey.isBlank()) return null
        val now = clock()
        val snapshot = synchronized(lock) {
            val trace = active[songKey] ?: return null
            if (trace.logged) return null
            val elapsed = (now - trace.startedAtMs).coerceAtLeast(0L)
            if (trace.playerReadyOffsetMs == null) trace.playerReadyOffsetMs = elapsed
            trace.firstAudioOffsetMs = elapsed
            trace.logged = true
            active.remove(songKey)
            trace.snapshot().also { snap ->
                if (recent.size >= MAX_RECENT_SNAPSHOTS) recent.removeFirst()
                recent.addLast(snap)
            }
        }
        AppLog.i(TAG, snapshot.formatSummary())
        return snapshot
    }

    fun latestSnapshot(songKey: String? = null): TraceSnapshot? = synchronized(lock) {
        if (songKey == null) recent.lastOrNull()
        else recent.lastOrNull { it.songKey == songKey }
    }

    fun recentSnapshots(): List<TraceSnapshot> = synchronized(lock) { recent.toList() }

    internal fun resetForTest(customClock: () -> Long = { System.currentTimeMillis() }) {
        synchronized(lock) {
            clock = customClock
            active.clear()
            recent.clear()
            currentSongKey = ""
        }
    }

    private fun appleKey(adamId: String): String =
        if (adamId.startsWith("apple:")) adamId else "apple:$adamId"
}
