package com.github.mytv.music.playback

import android.net.Uri
import androidx.media3.common.C
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.DataSource
import androidx.media3.datasource.DataSourceException
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.HttpDataSource
import androidx.media3.datasource.TransferListener
import com.github.mytv.music.AppLog
import com.github.mytv.music.data.native.NativeHttp
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.Call
import okhttp3.Callback
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.util.LinkedHashMap
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * 从重写后的 Apple HLS 媒体清单里提取第一段音频切片地址和字节范围。
 * 供相邻曲目纯内存预缓冲使用：只取第一段开头最多 [AppleSegmentPrebuffer.MAX_PREBUFFER_BYTES]，
 * 绝不下载整曲。
 */
internal object AppleHlsFirstSegment {
    private val BYTERANGE_REGEX = Regex("""#EXT-X-BYTERANGE:(\d+)(?:@(\d+))?""")

    data class Target(
        val uri: String,
        val offset: Long,
        /** 清单声明的该段完整长度；非 BYTERANGE 切片为 [C.LENGTH_UNSET]。 */
        val length: Long,
    )

    fun extract(playlistBody: String): Target? {
        if (playlistBody.isBlank()) return null
        var seenExtInf = false
        var rangeOffset = 0L
        var rangeLength = C.LENGTH_UNSET.toLong()
        for (rawLine in playlistBody.lineSequence()) {
            val line = rawLine.trim()
            if (line.isEmpty()) continue
            when {
                line.startsWith("#EXTINF:") -> seenExtInf = true
                // RFC 8216 允许 #EXT-X-BYTERANGE 位于 #EXTINF 之前或之后；#EXT-X-MAP 不以此开头，不会误匹配
                line.startsWith("#EXT-X-BYTERANGE:") -> {
                    val match = BYTERANGE_REGEX.find(line)
                    val len = match?.groupValues?.getOrNull(1)?.toLongOrNull()
                    val off = match?.groupValues?.getOrNull(2)?.takeIf { it.isNotEmpty() }?.toLongOrNull()
                    if (len != null && len > 0L) {
                        rangeLength = len
                        if (off != null) rangeOffset = off
                    }
                }
                !line.startsWith("#") && seenExtInf -> {
                    if (!line.startsWith("http://", ignoreCase = true) && !line.startsWith("https://", ignoreCase = true)) {
                        return null
                    }
                    return Target(uri = line, offset = rangeOffset, length = rangeLength)
                }
            }
        }
        return null
    }
}

/**
 * Apple 相邻曲目（下一首 / 上一首）的纯内存首段预缓冲。
 *
 * 设计约束：
 * - 严格上限：最多保留 [maxTracks] 首（默认 2 首）、每首最多 [maxBytesPerTrack]（默认 192 KB，
 *   约 256kbps AAC 开头 6 秒，总内存 ≤ 384 KB）；
 * - 严格限流：流式只读最多 [maxBytesPerTrack] 字节即中止连接，且非零偏移 Range 请求若上游
 *   忽略 Range 返回 200 OK 时直接放弃，绝不下整曲或把 0 偏移字节误当成非零偏移缓存；
 * - 零落盘：完全驻留易失内存，关闭播放缓存（[PlaybackCachePolicy.enabled] == false）时
 *   不写任何磁盘字节，与缓存开关语义完全正交；
 * - 无缝衔接：播放器读取首段切片时先在 < 1ms 内从内存吐出前 ~6 秒，读到边界后透明打开上游
 *   [DataSource] 续读该切片剩余字节，既保证切歌 ≤ 50ms，又不预下整曲。
 */
@androidx.annotation.OptIn(UnstableApi::class)
internal class AppleSegmentPrebuffer(
    private val maxTracks: Int = DEFAULT_MAX_TRACKS,
    private val maxBytesPerTrack: Int = MAX_PREBUFFER_BYTES,
    private val clientProvider: () -> OkHttpClient = { NativeHttp.client },
) {
    private data class Key(val uri: String, val offset: Long)

    private data class RangeFetchResult(
        val bytes: ByteArray,
        val totalResourceLength: Long,
        val reachedResourceEof: Boolean,
    )

    internal data class Entry(
        val trackKey: String,
        val uri: String,
        val offset: Long,
        val bytes: ByteArray,
        /** 完整切片长度（已知时）；小于 0 表示未知长度。 */
        val totalSegmentLength: Long,
        /** 是否已经涵盖了完整切片（无需再打开上游续读尾部）。 */
        val complete: Boolean,
    )

    private val lock = Any()
    private val entries = LinkedHashMap<Key, Entry>(maxTracks + 2, 0.75f, true)
    private val inFlightCall = AtomicReference<Call?>(null)

    fun hasPrebuffered(uri: String, offset: Long): Boolean = synchronized(lock) {
        entries[Key(uri, offset)] != null
    }

    fun hasTrack(trackKey: String): Boolean = synchronized(lock) {
        entries.values.any { it.trackKey == trackKey }
    }

    fun cachedCount(): Int = synchronized(lock) { entries.size }

    fun totalCachedBytes(): Int = synchronized(lock) { entries.values.sumOf { it.bytes.size } }

    /**
     * 预拉取单曲首段开头最多 [maxBytesPerTrack] 字节到内存。
     * 严格串行：若已有在途预拉取，先取消旧的再发起新的，避免并发抢占当前播放带宽。
     */
    suspend fun prebuffer(
        trackKey: String,
        target: AppleHlsFirstSegment.Target,
        userAgent: String = USER_AGENT,
    ): Boolean {
        if (trackKey.isBlank() || target.uri.isBlank()) return false
        val key = Key(target.uri, target.offset)
        synchronized(lock) {
            if (entries[key] != null) return true
        }
        val fetchLen = if (target.length > 0L) {
            minOf(target.length, maxBytesPerTrack.toLong())
        } else {
            maxBytesPerTrack.toLong()
        }
        if (fetchLen <= 0L) return false
        val rangeEnd = target.offset + fetchLen - 1L
        val request = Request.Builder()
            .url(target.uri)
            .get()
            .header("User-Agent", userAgent)
            .header("Range", "bytes=${target.offset}-$rangeEnd")
            .build()
        val call = clientProvider().newCall(request)
        inFlightCall.getAndSet(call)?.cancel()
        return try {
            val fetched = executeBoundedRange(call, target.offset, fetchLen.toInt()) ?: return false
            if (fetched.bytes.isEmpty()) return false
            val resolvedTotalSegmentLength = when {
                target.length > 0L -> target.length
                fetched.totalResourceLength > target.offset -> fetched.totalResourceLength - target.offset
                else -> C.LENGTH_UNSET.toLong()
            }
            val complete = when {
                resolvedTotalSegmentLength > 0L -> fetched.bytes.size.toLong() >= resolvedTotalSegmentLength
                else -> fetched.reachedResourceEof && fetched.bytes.size.toLong() < fetchLen
            }
            putEntry(
                Entry(
                    trackKey = trackKey,
                    uri = target.uri,
                    offset = target.offset,
                    bytes = fetched.bytes,
                    totalSegmentLength = resolvedTotalSegmentLength,
                    complete = complete,
                ),
            )
            AppLog.d(
                TAG,
                "内存首段预缓冲完成 $trackKey ${fetched.bytes.size / 1024}KB complete=$complete",
            )
            true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            AppLog.d(TAG, "内存首段预缓冲跳过 $trackKey: ${e.message?.take(100)}")
            false
        } finally {
            inFlightCall.compareAndSet(call, null)
        }
    }

    /** 仅保留指定曲目集合的内存首段，其余立刻释放（队列变更/切歌/切网时调用）。 */
    fun retainOnly(keepTrackKeys: Set<String>) {
        synchronized(lock) {
            val iterator = entries.entries.iterator()
            while (iterator.hasNext()) {
                if (iterator.next().value.trackKey !in keepTrackKeys) {
                    iterator.remove()
                }
            }
        }
    }

    fun invalidateTrack(trackKey: String) {
        synchronized(lock) {
            val iterator = entries.entries.iterator()
            while (iterator.hasNext()) {
                if (iterator.next().value.trackKey == trackKey) {
                    iterator.remove()
                }
            }
        }
    }

    fun clear() {
        inFlightCall.getAndSet(null)?.cancel()
        synchronized(lock) { entries.clear() }
    }

    internal fun putForTest(
        trackKey: String,
        uri: String,
        offset: Long,
        bytes: ByteArray,
        totalSegmentLength: Long = C.LENGTH_UNSET.toLong(),
        complete: Boolean = totalSegmentLength > 0L && bytes.size.toLong() >= totalSegmentLength,
    ) {
        putEntry(Entry(trackKey, uri, offset, bytes, totalSegmentLength, complete))
    }

    private fun putEntry(entry: Entry) {
        val key = Key(entry.uri, entry.offset)
        synchronized(lock) {
            entries.remove(key)
            entries[key] = entry
            val distinctTracks = entries.values.map { it.trackKey }.toMutableList()
            while (distinctTracks.distinct().size > maxTracks || entries.size > maxTracks) {
                val eldestKey = entries.entries.firstOrNull()?.key ?: break
                entries.remove(eldestKey)
                distinctTracks.clear()
                distinctTracks += entries.values.map { it.trackKey }
            }
        }
    }

    internal fun findMatch(uri: String, position: Long): Entry? = synchronized(lock) {
        entries.values.firstOrNull { entry ->
            entry.uri == uri && position >= entry.offset && position < entry.offset + entry.bytes.size
        }
    }

    fun wrapFactory(upstream: DataSource.Factory): DataSource.Factory =
        PrebufferDataSourceFactory(upstream)

    private inner class PrebufferDataSourceFactory(
        private val upstream: DataSource.Factory,
    ) : DataSource.Factory {
        override fun createDataSource(): DataSource = PrebufferDataSource(upstream)
    }

    private inner class PrebufferDataSource(
        private val upstream: DataSource.Factory,
    ) : DataSource {
        private val listeners = mutableListOf<TransferListener>()
        private var currentSpec: DataSpec? = null
        private var matchedEntry: Entry? = null
        private var ramCursor: Int = 0
        private var ramLimit: Int = 0
        private var tailOffset: Long = 0L
        private var tailRemainingLength: Long = 0L
        private var needsTail: Boolean = false
        private var tailDelegate: DataSource? = null
        private var directDelegate: DataSource? = null

        override fun addTransferListener(transferListener: TransferListener) {
            listeners += transferListener
        }

        override fun open(dataSpec: DataSpec): Long {
            resetState()
            currentSpec = dataSpec
            val uriString = dataSpec.uri.toString()
            val entry = if (dataSpec.uri.scheme.equals("https", ignoreCase = true) ||
                dataSpec.uri.scheme.equals("http", ignoreCase = true)
            ) {
                findMatch(uriString, dataSpec.position)
            } else {
                null
            }
            if (entry == null) {
                val startedAt = System.nanoTime()
                val delegate = upstream.createDataSource()
                listeners.forEach(delegate::addTransferListener)
                directDelegate = delegate
                val result = delegate.open(dataSpec)
                if (AppleCdnFactory.covers(dataSpec.uri.scheme, dataSpec.uri.host)) {
                    val elapsedMs = (System.nanoTime() - startedAt) / 1_000_000L
                    PlaybackLatencyTracer.markFirstSegment(
                        songKey = null,
                        source = PlaybackLatencyTracer.SegmentSource.Network,
                        latencyMs = elapsedMs,
                    )
                }
                return result
            }

            matchedEntry = entry
            val startInEntry = (dataSpec.position - entry.offset).toInt()
            val availableRam = entry.bytes.size - startInEntry
            if (dataSpec.length != C.LENGTH_UNSET.toLong()) {
                val servedFromRam = minOf(availableRam.toLong(), dataSpec.length).toInt()
                ramCursor = startInEntry
                ramLimit = startInEntry + servedFromRam
                val remaining = dataSpec.length - servedFromRam
                tailOffset = dataSpec.position + servedFromRam
                if (remaining > 0L && !entry.complete) {
                    needsTail = true
                    tailRemainingLength = remaining
                } else {
                    needsTail = false
                    tailRemainingLength = 0L
                }
                PlaybackLatencyTracer.markFirstSegment(
                    songKey = entry.trackKey,
                    source = PlaybackLatencyTracer.SegmentSource.RamPrebuffer,
                    latencyMs = 0L,
                )
                return if (entry.complete) servedFromRam.toLong() else dataSpec.length
            } else {
                ramCursor = startInEntry
                ramLimit = entry.bytes.size
                tailOffset = entry.offset + entry.bytes.size
                val knownEnd = if (entry.totalSegmentLength > 0L) entry.offset + entry.totalSegmentLength else -1L
                val remaining = if (knownEnd > 0L) (knownEnd - tailOffset).coerceAtLeast(0L) else C.LENGTH_UNSET.toLong()
                needsTail = !entry.complete && (remaining == C.LENGTH_UNSET.toLong() || remaining > 0L)
                tailRemainingLength = remaining
                PlaybackLatencyTracer.markFirstSegment(
                    songKey = entry.trackKey,
                    source = PlaybackLatencyTracer.SegmentSource.RamPrebuffer,
                    latencyMs = 0L,
                )
                return when {
                    entry.complete -> availableRam.toLong()
                    knownEnd > 0L -> (knownEnd - dataSpec.position).coerceAtLeast(availableRam.toLong())
                    else -> C.LENGTH_UNSET.toLong()
                }
            }
        }

        override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
            if (length == 0) return 0
            directDelegate?.let { return it.read(buffer, offset, length) }
            val entry = matchedEntry ?: return C.RESULT_END_OF_INPUT
            if (ramCursor < ramLimit) {
                val count = minOf(length, ramLimit - ramCursor)
                System.arraycopy(entry.bytes, ramCursor, buffer, offset, count)
                ramCursor += count
                return count
            }
            if (!needsTail) return C.RESULT_END_OF_INPUT
            val tail = tailDelegate ?: openTail() ?: return C.RESULT_END_OF_INPUT
            return tail.read(buffer, offset, length)
        }

        private fun openTail(): DataSource? {
            val baseSpec = currentSpec ?: return null
            val tailSpec = baseSpec.buildUpon()
                .setPosition(tailOffset)
                .setLength(tailRemainingLength)
                .build()
            val delegate = upstream.createDataSource()
            listeners.forEach(delegate::addTransferListener)
            val opened = try {
                delegate.open(tailSpec)
            } catch (e: HttpDataSource.InvalidResponseCodeException) {
                // 非 BYTERANGE 切片恰好等于 maxBytesPerTrack 时，续读边界会收到 416，视为干净 EOF
                runCatching { delegate.close() }
                if (tailRemainingLength == C.LENGTH_UNSET.toLong() && e.responseCode == 416) {
                    needsTail = false
                    return null
                }
                throw e
            } catch (e: DataSourceException) {
                runCatching { delegate.close() }
                if (tailRemainingLength == C.LENGTH_UNSET.toLong() && e.reason == DataSourceException.POSITION_OUT_OF_RANGE) {
                    needsTail = false
                    return null
                }
                throw e
            }
            if (opened == 0L) {
                delegate.close()
                needsTail = false
                return null
            }
            tailDelegate = delegate
            return delegate
        }

        override fun getUri(): Uri? =
            directDelegate?.uri ?: tailDelegate?.uri ?: currentSpec?.uri

        override fun getResponseHeaders(): Map<String, List<String>> =
            directDelegate?.responseHeaders ?: tailDelegate?.responseHeaders ?: emptyMap()

        override fun close() {
            resetState()
        }

        private fun resetState() {
            try {
                directDelegate?.close()
            } finally {
                directDelegate = null
                try {
                    tailDelegate?.close()
                } finally {
                    tailDelegate = null
                    matchedEntry = null
                    currentSpec = null
                    ramCursor = 0
                    ramLimit = 0
                    tailOffset = 0L
                    tailRemainingLength = 0L
                    needsTail = false
                }
            }
        }
    }

    /**
     * 流式读取最多 [maxBytes] 字节：
     * - 非零偏移 Range 请求遇到非 206（例如代理忽略 Range 回 200 整曲）直接放弃，绝不下整曲或污染偏移；
     * - 达到 [maxBytes] 立刻取消底层 call 并关闭响应，确保不超额消耗流量。
     */
    private suspend fun executeBoundedRange(
        call: Call,
        expectedOffset: Long,
        maxBytes: Int,
    ): RangeFetchResult? = suspendCancellableCoroutine { continuation ->
        continuation.invokeOnCancellation { runCatching { call.cancel() } }
        call.enqueue(object : Callback {
            override fun onFailure(call: Call, e: IOException) {
                if (continuation.isActive) continuation.resumeWithException(e)
            }

            override fun onResponse(call: Call, response: Response) {
                response.use { resp ->
                    val okCode = if (expectedOffset > 0L) resp.code == 206 else (resp.code == 206 || resp.code == 200)
                    if (!okCode) {
                        call.cancel()
                        if (continuation.isActive) continuation.resume(null)
                        return
                    }
                    val totalFromRange = parseContentRangeTotal(resp.header("Content-Range"))
                    val totalFromLength = if (resp.code == 200) resp.header("Content-Length")?.toLongOrNull() ?: -1L else -1L
                    val totalResourceLength = if (totalFromRange > 0L) totalFromRange else totalFromLength

                    val body = resp.body
                    if (body == null) {
                        if (continuation.isActive) continuation.resume(null)
                        return
                    }
                    val out = ByteArrayOutputStream(minOf(maxBytes, 32 * 1024))
                    val buf = ByteArray(8 * 1024)
                    var eof = false
                    val source = body.source()
                    while (out.size() < maxBytes) {
                        val toRead = minOf(buf.size, maxBytes - out.size())
                        val read = runCatching { source.read(buf, 0, toRead) }.getOrElse { err ->
                            if (continuation.isActive) continuation.resumeWithException(err)
                            return
                        }
                        if (read < 0) {
                            eof = true
                            break
                        }
                        if (read > 0) out.write(buf, 0, read)
                    }
                    // 上游若还有多余字节（如异常返回大于 Range 的流），立刻 cancel 避免后台继续下载整曲
                    if (!eof) runCatching { call.cancel() }
                    if (continuation.isActive) {
                        continuation.resume(
                            RangeFetchResult(
                                bytes = out.toByteArray(),
                                totalResourceLength = totalResourceLength,
                                reachedResourceEof = eof,
                            ),
                        )
                    }
                }
            }
        })
    }

    companion object {
        private const val TAG = "ApplePrebuf"
        private const val USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        private val CONTENT_RANGE_TOTAL = Regex("""bytes\s+\d+-\d+/(\d+)""", RegexOption.IGNORE_CASE)

        /** 单曲最多预缓冲 192 KB（256kbps AAC 约 6 秒音频），绝不预下整曲。 */
        const val MAX_PREBUFFER_BYTES = 192 * 1024

        /** 最多同时在内存保留 2 首相邻曲目（下一首 + 上一首），总内存 ≤ 384 KB。 */
        const val DEFAULT_MAX_TRACKS = 2

        internal fun parseContentRangeTotal(header: String?): Long =
            header?.let { CONTENT_RANGE_TOTAL.find(it)?.groupValues?.getOrNull(1)?.toLongOrNull() } ?: -1L
    }
}
