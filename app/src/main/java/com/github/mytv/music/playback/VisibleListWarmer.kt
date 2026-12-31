package com.github.mytv.music.playback

import com.github.mytv.music.AppLog
import com.github.mytv.music.data.Song
import com.github.mytv.music.data.native.AppleProvider
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit

/**
 * Apple Music 当前可见列表超轻量预备调度器。
 *
 * 严格边界（防风控、低流量、不抢占前台播放）：
 * - 停稳防抖：列表刷新/停留 [debounceMs]（默认 400ms）后再启动，快速翻页自动取消；
 * - 数量上限：每批仅预备前 [maxSongsPerBatch]（默认 5）首自带 `apple_hls` 的曲目；
 * - 速率上限：全局滑动 60 秒窗口最多 [maxSongsPerMinute]（默认 12）首；
 * - 并发上限：信号量严格锁在 [maxConcurrency]（默认 2）；
 * - 仅走静态 CDN：0 次 `amp-api`、0 次 DRM 授权、0 字节音频分片（单曲 ~4KB）；
 * - 前台让路：前台点歌/切歌解析进行中自动让路暂停，绝不抢占起播关键路径。
 */
internal class VisibleListWarmer(
    private val scope: CoroutineScope,
    private val isEnabled: () -> Boolean,
    private val isForegroundBusy: () -> Boolean = { false },
    private val isAlreadyCached: (Song) -> Boolean,
    private val onAppleListEntered: () -> Unit = {},
    private val warmSong: suspend (Song) -> Boolean,
    private val debounceMs: Long = DEFAULT_DEBOUNCE_MS,
    private val maxSongsPerBatch: Int = DEFAULT_MAX_SONGS_PER_BATCH,
    private val maxConcurrency: Int = DEFAULT_MAX_CONCURRENCY,
    private val maxSongsPerMinute: Int = DEFAULT_MAX_SONGS_PER_MINUTE,
    private val clock: () -> Long = System::currentTimeMillis,
) {
    private val rateLock = Any()
    private val recentTimestamps = ArrayDeque<Long>()
    private val semaphore = Semaphore(maxConcurrency.coerceAtLeast(1))
    private var job: Job? = null
    private var lastBatchKey: String = ""

    fun onSongsVisible(songs: List<Song>) {
        val eligible = songs.asSequence()
            .filter { it.source == "apple" && it.id.isNotBlank() }
            .filter { !it.extra[AppleProvider.EXTRA_APPLE_HLS].isNullOrBlank() }
            .distinctBy { it.id }
            .take(maxSongsPerBatch)
            .toList()
        if (eligible.isEmpty()) return
        if (!isEnabled()) return
        // 进入 Apple 列表时先借机预热授权主机 TLS（受 45s 冷却保护，不会刷请求）
        onAppleListEntered()

        val batchKey = eligible.joinToString(",") { it.id }
        if (batchKey == lastBatchKey && job?.isActive == true) return
        job?.cancel()
        lastBatchKey = batchKey
        job = scope.launch {
            if (debounceMs > 0L) delay(debounceMs)
            if (!isEnabled()) return@launch
            val toWarm = eligible.filterNot(isAlreadyCached)
            if (toWarm.isEmpty()) return@launch
            var warmed = 0
            coroutineScope {
                toWarm.map { song ->
                    async {
                        if (!isEnabled() || isForegroundBusy()) return@async false
                        semaphore.withPermit {
                            if (!isEnabled() || isForegroundBusy() || isAlreadyCached(song)) return@withPermit false
                            if (!tryConsumeQuota()) return@withPermit false
                            try {
                                warmSong(song)
                            } catch (e: CancellationException) {
                                throw e
                            } catch (e: Throwable) {
                                AppLog.d(TAG, "列表轻量预备跳过 ${song.name}: ${e.message?.take(80)}")
                                false
                            }
                        }
                    }
                }.awaitAll().forEach { if (it) warmed++ }
            }
            if (warmed > 0) {
                AppLog.d(TAG, "可见列表超轻量预备完成 $warmed/${toWarm.size} 首（仅清单/init，0 音频 0 DRM）")
            }
        }
    }

    fun cancel() {
        job?.cancel()
        job = null
        lastBatchKey = ""
    }

    private fun tryConsumeQuota(): Boolean {
        val now = clock()
        synchronized(rateLock) {
            while (recentTimestamps.isNotEmpty() && now - recentTimestamps.first() >= RATE_WINDOW_MS) {
                recentTimestamps.removeFirst()
            }
            if (recentTimestamps.size >= maxSongsPerMinute) return false
            recentTimestamps.addLast(now)
            return true
        }
    }

    companion object {
        private const val TAG = "AppleListWarm"
        const val DEFAULT_DEBOUNCE_MS = 400L
        const val DEFAULT_MAX_SONGS_PER_BATCH = 5
        const val DEFAULT_MAX_CONCURRENCY = 2
        const val DEFAULT_MAX_SONGS_PER_MINUTE = 12
        const val RATE_WINDOW_MS = 60_000L
    }
}
