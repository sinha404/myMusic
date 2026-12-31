package com.github.mytv.music.playback

import androidx.media3.common.util.UnstableApi

/**
 * 进程内 Apple Music 播放预备桥接层。
 *
 * 解耦 [com.github.mytv.music.data.native.AppleProvider] / [com.github.mytv.music.ui.MusicViewModel]
 * 与 [PlaybackService] 的直接依赖：
 * - [PlaybackService] 创建时挂载 [AppleDrmSessionPool] 与 [AppleSegmentPrebuffer]，销毁时卸载；
 * - [AppleProvider] 在拿到 HLS 媒体清单 PSSH 的第一时间即可并行触发 `preacquireSession`，把
 *   `init.mp4` 下载和首段音频拉取隐藏在 DRM 授权 RTT 背后；
 * - 队列预取器对相邻曲目（下一首 / 上一首）同步触发 DRM 预授权与 ≤ 192 KB 内存首段预缓冲；
 * - 单测可注入轻量替身验证并行时序，无需启动真实 Android Service。
 */
@UnstableApi
object ApplePlaybackPreloader {
    interface Backend {
        fun preacquireDrm(trackKey: String, adamId: String, pssh: String, isLibrary: Boolean = false): Boolean
        suspend fun prebufferFirstSegment(trackKey: String, playlistBody: String): Boolean
        fun retainOnly(keepTrackKeys: Set<String>)
        fun invalidateTrack(trackKey: String)
        fun clearAll()
    }

    @Volatile
    internal var backend: Backend? = null

    fun attach(instance: Backend) {
        backend = instance
    }

    fun detach(instance: Backend) {
        if (backend === instance) backend = null
    }

    fun preacquireDrm(
        trackKey: String,
        adamId: String,
        pssh: String,
        isLibrary: Boolean = false,
    ): Boolean = backend?.preacquireDrm(trackKey, adamId, pssh, isLibrary) ?: false

    suspend fun prebufferFirstSegment(trackKey: String, playlistBody: String): Boolean =
        backend?.prebufferFirstSegment(trackKey, playlistBody) ?: false

    fun retainOnly(keepTrackKeys: Set<String>) {
        backend?.retainOnly(keepTrackKeys)
    }

    fun invalidateTrack(trackKey: String) {
        backend?.invalidateTrack(trackKey)
    }

    fun clearAll() {
        backend?.clearAll()
    }
}
