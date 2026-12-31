package com.github.mytv.music.playback

import android.os.Handler
import android.os.Looper
import androidx.media3.common.C
import androidx.media3.common.DrmInitData
import androidx.media3.common.Format
import androidx.media3.common.MimeTypes
import androidx.media3.common.util.UnstableApi
import androidx.media3.exoplayer.analytics.PlayerId
import androidx.media3.exoplayer.drm.DefaultDrmSessionManager
import androidx.media3.exoplayer.drm.DrmSessionEventListener
import androidx.media3.exoplayer.drm.DrmSessionManager
import androidx.media3.exoplayer.drm.ExoMediaDrm
import androidx.media3.exoplayer.drm.MediaDrmCallback
import androidx.media3.exoplayer.source.MediaSource
import com.github.mytv.music.AppLog
import com.github.mytv.music.data.native.AppleHlsManifest
import java.util.LinkedHashMap

/**
 * Apple Music Widevine [DrmSessionManager] 有界缓存池与预授权调度器。
 *
 * 核心职责：
 * 1. 按 `licenseUri` 有界 LRU 复用绑定在当前主播放器 `playbackLooper` 上的 [DrmSessionManager]；
 * 2. 其他播放器的 looper（例如 [CrossfadeController] 预载副播放器或 K 歌伴唱）通过 [getOrCreateFor]
 *    拿到独立的未入池管理器，绝不跨 looper 共享实例，杜绝 `initPlaybackLooper` 崩溃；
 * 3. 在播放线程 Looper 上调用 [DrmSessionManager.preacquireSession]，构造与
 *    Media3 `HlsPlaylistParser` 字节级一致的 `SchemeData(WIDEVINE_UUID, VIDEO_MP4, psshBytes)`，
 *    使正式起播与切歌时 `HlsSampleStreamWrapper.acquireSession` 直接命中在途或已就绪的 CDM 会话；
 * 4. 严格限制同时持有的预授权槽位上限（默认最多 [maxPreacquiredSlots] = 3，避免低端设备硬件 CDM 会话耗尽）；
 * 5. 预授权失败（含同步回调与异步回调）时立刻摘除并配平释放，绝不污染正式起播；
 * 6. 底层仍走 [WidevineMediaDrm.PROVIDER]，完整保留 L1→L3 自动回退语义。
 */
@UnstableApi
internal class AppleDrmSessionPool(
    private val cookieProvider: () -> String,
    private val maxManagers: Int = DEFAULT_MAX_MANAGERS,
    private val maxPreacquiredSlots: Int = DEFAULT_MAX_PREACQUIRED_SLOTS,
    private val sessionKeepaliveMs: Long = DEFAULT_KEEPALIVE_MS,
    private val drmProvider: ExoMediaDrm.Provider = WidevineMediaDrm.PROVIDER,
    private val callbackFactory: (adamId: String, pssh: String, isLibrary: Boolean) -> MediaDrmCallback = { adamId, pssh, isLibrary ->
        AppleWidevineDrmCallback(
            cookieProvider = cookieProvider,
            adamId = adamId,
            pssh = pssh,
            isLibrary = isLibrary,
        )
    },
    private val managerFactory: (MediaDrmCallback) -> DrmSessionManager = { callback ->
        DefaultDrmSessionManager.Builder()
            .setMultiSession(true)
            .setSessionKeepaliveMs(sessionKeepaliveMs)
            .setUuidAndExoMediaDrmProvider(C.WIDEVINE_UUID, drmProvider)
            .build(callback)
    },
    /** 允许 JVM 单测直接同步执行，真机上默认投递到播放器的 playbackLooper。 */
    private val postToLooper: (Looper, Runnable) -> Unit = { looper, block ->
        if (Looper.myLooper() === looper) block.run() else Handler(looper).post(block)
    },
) {
    private class PreacquiredSlot(
        val trackKey: String,
        val adamId: String,
        val licenseUri: String,
        val manager: DrmSessionManager,
        val reference: DrmSessionManager.DrmSessionReference,
        val dispatcher: DrmSessionEventListener.EventDispatcher,
        val listener: DrmSessionEventListener,
        @Volatile var keysReady: Boolean = false,
        @Volatile var released: Boolean = false,
    )

    private val lock = Any()
    private val managers = object : LinkedHashMap<String, DrmSessionManager>(maxManagers + 2, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, DrmSessionManager>?): Boolean =
            size > maxManagers
    }
    private val preacquired = LinkedHashMap<String, PreacquiredSlot>(maxPreacquiredSlots + 2, 0.75f, true)

    @Volatile
    private var playbackLooper: Looper? = null

    /** 绑定当前主播放器的 playbackLooper；跨播放器换主时自动释放旧 looper 上的预授权与管理器。 */
    fun bindPlaybackLooper(looper: Looper?) {
        val oldLooper: Looper?
        val staleSlots: List<PreacquiredSlot>
        synchronized(lock) {
            if (playbackLooper === looper) return
            oldLooper = playbackLooper
            playbackLooper = looper
            staleSlots = preacquired.values.toList()
            preacquired.clear()
            managers.clear()
        }
        if (staleSlots.isNotEmpty() && oldLooper != null) {
            postToLooper(oldLooper, Runnable { staleSlots.forEach(::releaseSlotOnPlaybackThread) })
        }
    }

    /**
     * 给 `DefaultMediaSourceFactory.setDrmSessionManagerProvider` 调用：
     * - 调用方属于当前主播放器的 [ownerLooper] 时，命中并复用池化/预授权管理器；
     * - 其他播放器（如交叉淡化副播放器、K 歌独立解码器）直接新建未入池实例，避免跨 looper 复用崩溃。
     */
    fun getOrCreateFor(ownerLooper: Looper?, licenseUri: String): DrmSessionManager {
        val params = AppleWidevineDrmCallback.parseQuery(licenseUri)
        val adamId = params["adamId"].orEmpty()
        val pssh = params["pssh"].orEmpty()
        val isLibrary = params["library"] == "1"
        val usePool = ownerLooper != null && synchronized(lock) { ownerLooper === playbackLooper }
        if (!usePool) {
            return createUnpooledManager(adamId, pssh, isLibrary)
        }
        val readySlot = synchronized(lock) { preacquired[licenseUri]?.takeIf { !it.released } }
        if (readySlot != null) {
            if (readySlot.keysReady) {
                PlaybackLatencyTracer.markDrmReady(
                    adamId = adamId,
                    preacquiredHit = true,
                    securityLevel = if (WidevineMediaDrm.l1Unusable) "L3" else "",
                )
            } else {
                PlaybackLatencyTracer.markDrmStart(adamId = adamId, preacquiredHit = true)
            }
        }
        return getOrCreateInternal(licenseUri, adamId, pssh, isLibrary)
    }

    /** 单播放器场景或单测便捷入口。 */
    fun getOrCreate(licenseUri: String): DrmSessionManager = getOrCreateFor(playbackLooper, licenseUri)

    private fun createUnpooledManager(adamId: String, pssh: String, isLibrary: Boolean): DrmSessionManager {
        AppLog.i(TAG, "建独立 Widevine session manager adamId=$adamId pssh=${pssh.length}B")
        return managerFactory(callbackFactory(adamId, pssh, isLibrary))
    }

    private fun getOrCreateInternal(
        licenseUri: String,
        adamId: String,
        pssh: String,
        isLibrary: Boolean,
    ): DrmSessionManager = synchronized(lock) {
        managers.getOrPut(licenseUri) {
            AppLog.i(
                TAG,
                "建 Widevine session manager adamId=$adamId pssh=${pssh.length}B",
            )
            managerFactory(callbackFactory(adamId, pssh, isLibrary))
        }
    }

    /**
     * 在播放线程上提前发起 Widevine 会话预获取（[DrmSessionManager.preacquireSession]）。
     * - 媒体清单拿到 PSSH 的瞬间即可调用，与 `init.mp4` 下载和首段拉取彻底并行；
     * - 相邻曲目预解析完成时调用，使切歌瞬间直接命中 CDM 内存密钥。
     */
    fun preacquire(
        trackKey: String,
        adamId: String,
        pssh: String,
        isLibrary: Boolean = false,
    ): Boolean {
        val looper = synchronized(lock) { playbackLooper } ?: return false
        if (adamId.isBlank() || pssh.isBlank()) return false
        val format = buildWidevineFormat(pssh) ?: return false
        val licenseUri = AppleWidevineDrmCallback.licenseUri(adamId, pssh, isLibrary)
        synchronized(lock) {
            if (preacquired.containsKey(licenseUri)) return true
        }
        postToLooper(looper, Runnable {
            if (playbackLooper !== looper) return@Runnable
            preacquireOnPlaybackThread(looper, trackKey, adamId, pssh, isLibrary, licenseUri, format)
        })
        return true
    }

    private fun preacquireOnPlaybackThread(
        looper: Looper,
        trackKey: String,
        adamId: String,
        pssh: String,
        isLibrary: Boolean,
        licenseUri: String,
        format: Format,
    ) {
        val evicted = mutableListOf<PreacquiredSlot>()
        val manager: DrmSessionManager
        synchronized(lock) {
            if (playbackLooper !== looper) return
            if (preacquired.containsKey(licenseUri)) return
            while (preacquired.size >= maxPreacquiredSlots) {
                val eldestKey = preacquired.entries.firstOrNull()?.key ?: break
                preacquired.remove(eldestKey)?.let(evicted::add)
            }
            manager = getOrCreateInternal(licenseUri, adamId, pssh, isLibrary)
        }
        evicted.forEach(::releaseSlotOnPlaybackThread)

        val dispatcher = DrmSessionEventListener.EventDispatcher()
        var slotRef: PreacquiredSlot? = null
        var failedEarly = false
        val listener = object : DrmSessionEventListener {
            override fun onDrmKeysLoaded(windowIndex: Int, mediaPeriodId: MediaSource.MediaPeriodId?) {
                slotRef?.keysReady = true
                AppLog.d(TAG, "预授权密钥就绪 adamId=$adamId")
                PlaybackLatencyTracer.markDrmReady(
                    adamId = adamId,
                    preacquiredHit = true,
                    securityLevel = if (WidevineMediaDrm.l1Unusable) "L3" else "",
                )
            }

            override fun onDrmSessionManagerError(
                windowIndex: Int,
                mediaPeriodId: MediaSource.MediaPeriodId?,
                error: Exception,
            ) {
                AppLog.w(TAG, "预授权失败，释放槽位待正式起播重试 adamId=$adamId: ${error.message?.take(120)}")
                val owner = slotRef
                if (owner == null) {
                    failedEarly = true
                    return
                }
                val failed = synchronized(lock) {
                    val current = preacquired[licenseUri]
                    if (current === owner) preacquired.remove(licenseUri) else null
                }
                failed?.let(::releaseSlotOnPlaybackThread)
            }
        }
        val handler = runCatching { Handler(looper) }.getOrNull()
        if (handler != null) {
            dispatcher.addEventListener(handler, listener)
        }

        var prepared = false
        val reference = try {
            manager.setPlayer(looper, PlayerId.UNSET)
            manager.prepare()
            prepared = true
            manager.preacquireSession(dispatcher, format)
        } catch (error: Throwable) {
            AppLog.w(TAG, "触发 preacquireSession 异常 adamId=$adamId: ${error.message?.take(120)}")
            if (prepared) runCatching { manager.release() }
            if (handler != null) runCatching { dispatcher.removeEventListener(listener) }
            return
        }

        val slot = PreacquiredSlot(
            trackKey = trackKey,
            adamId = adamId,
            licenseUri = licenseUri,
            manager = manager,
            reference = reference,
            dispatcher = dispatcher,
            listener = listener,
        )
        slotRef = slot
        val dropSlot = failedEarly || synchronized(lock) {
            if (playbackLooper !== looper || preacquired.containsKey(licenseUri)) {
                true
            } else {
                preacquired[licenseUri] = slot
                false
            }
        }
        if (dropSlot) {
            releaseSlotOnPlaybackThread(slot)
        } else {
            AppLog.d(TAG, "已触发 Widevine preacquireSession adamId=$adamId (slots=${preacquiredCount()})")
        }
    }

    /** 仅保留指定曲目（当前 + 相邻）的预授权会话，其余立刻释放 CDM 引用。 */
    fun retainOnly(keepTrackKeys: Set<String>) {
        val looper: Looper?
        val toRelease = mutableListOf<PreacquiredSlot>()
        synchronized(lock) {
            looper = playbackLooper
            val iterator = preacquired.entries.iterator()
            while (iterator.hasNext()) {
                val entry = iterator.next()
                if (entry.value.trackKey !in keepTrackKeys) {
                    toRelease += entry.value
                    iterator.remove()
                }
            }
        }
        if (toRelease.isNotEmpty() && looper != null) {
            postToLooper(looper, Runnable { toRelease.forEach(::releaseSlotOnPlaybackThread) })
        }
    }

    /** 某首曲目播放失败换源时，立刻作废它的预授权与全部对应管理器缓存。 */
    fun invalidateTrack(trackKey: String) {
        val targetAdamId = trackKey.removePrefix("apple:")
        val looper: Looper?
        val toRelease = mutableListOf<PreacquiredSlot>()
        synchronized(lock) {
            looper = playbackLooper
            val slotIt = preacquired.entries.iterator()
            while (slotIt.hasNext()) {
                val entry = slotIt.next()
                if (entry.value.trackKey == trackKey || entry.value.adamId == targetAdamId) {
                    toRelease += entry.value
                    slotIt.remove()
                }
            }
            val mgrIt = managers.entries.iterator()
            while (mgrIt.hasNext()) {
                val uri = mgrIt.next().key
                if (AppleWidevineDrmCallback.parseQuery(uri)["adamId"] == targetAdamId) {
                    mgrIt.remove()
                }
            }
        }
        if (toRelease.isNotEmpty() && looper != null) {
            postToLooper(looper, Runnable { toRelease.forEach(::releaseSlotOnPlaybackThread) })
        }
    }

    /** 清空所有预授权与管理器缓存（如退出登录、切网/换档），但保持当前主播放器 looper 绑定。 */
    fun clearAll() {
        val looper: Looper?
        val toRelease: List<PreacquiredSlot>
        synchronized(lock) {
            looper = playbackLooper
            toRelease = preacquired.values.toList()
            preacquired.clear()
            managers.clear()
        }
        if (toRelease.isNotEmpty() && looper != null) {
            postToLooper(looper, Runnable { toRelease.forEach(::releaseSlotOnPlaybackThread) })
        }
    }

    /** 服务销毁时调用：释放全部预授权、清空管理器并解除 looper 绑定。 */
    fun releaseAll() {
        val looper: Looper?
        val toRelease: List<PreacquiredSlot>
        synchronized(lock) {
            looper = playbackLooper
            toRelease = preacquired.values.toList()
            preacquired.clear()
            managers.clear()
            playbackLooper = null
        }
        if (toRelease.isNotEmpty() && looper != null) {
            postToLooper(looper, Runnable { toRelease.forEach(::releaseSlotOnPlaybackThread) })
        }
    }

    fun preacquiredCount(): Int = synchronized(lock) { preacquired.size }

    fun isPreacquired(licenseUri: String): Boolean = synchronized(lock) {
        preacquired[licenseUri]?.released == false
    }

    fun isKeysReady(licenseUri: String): Boolean = synchronized(lock) {
        preacquired[licenseUri]?.let { !it.released && it.keysReady } == true
    }

    private fun releaseSlotOnPlaybackThread(slot: PreacquiredSlot) {
        if (slot.released) return
        slot.released = true
        runCatching { slot.dispatcher.removeEventListener(slot.listener) }
        runCatching { slot.reference.release() }
        runCatching { slot.manager.release() }
    }

    companion object {
        private const val TAG = "PlaybackDrm"
        const val DEFAULT_MAX_MANAGERS = 12
        const val DEFAULT_MAX_PREACQUIRED_SLOTS = 3
        const val DEFAULT_KEEPALIVE_MS = 5 * 60_000L

        /**
         * 构造与 Media3 `HlsPlaylistParser.parseDrmSchemeData` 完全一致的 [Format]，
         * 确保 `DefaultDrmSessionManager` 内部的 `SchemeData.equals` 精确命中。
         */
        internal fun buildWidevineFormat(psshUri: String): Format? {
            val base64 = psshUri.substringAfter("base64,", "")
            if (base64.isBlank()) return null
            val bytes = AppleHlsManifest.decodeBase64(base64)?.takeIf { it.isNotEmpty() } ?: return null
            val schemeData = DrmInitData.SchemeData(C.WIDEVINE_UUID, MimeTypes.VIDEO_MP4, bytes)
            val initData = DrmInitData(C.CENC_TYPE_cbcs, schemeData)
            return Format.Builder()
                .setSampleMimeType(MimeTypes.AUDIO_AAC)
                .setDrmInitData(initData)
                .build()
        }
    }
}
