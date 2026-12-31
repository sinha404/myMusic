package com.github.mytv.music.playback

import android.net.Uri
import android.os.Looper
import androidx.media3.common.C
import androidx.media3.common.Format
import androidx.media3.common.MimeTypes
import androidx.media3.common.Player
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.DataSource
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.TransferListener
import androidx.media3.exoplayer.analytics.PlayerId
import androidx.media3.exoplayer.drm.DrmSession
import androidx.media3.exoplayer.drm.DrmSessionEventListener
import androidx.media3.exoplayer.drm.DrmSessionManager
import com.github.mytv.music.AppLog
import com.github.mytv.music.aggregate.AggregationSettings
import com.github.mytv.music.aggregate.Resolution
import com.github.mytv.music.aggregate.SourcePolicy
import com.github.mytv.music.aggregate.SourceResolver
import com.github.mytv.music.aggregate.TrackMatcher
import com.github.mytv.music.aggregate.TrackSource
import com.github.mytv.music.data.MusicRepository
import com.github.mytv.music.data.Song
import com.github.mytv.music.data.native.AppleHlsManifest
import com.github.mytv.music.data.native.AppleHlsRewrite
import com.github.mytv.music.data.native.AppleProvider
import com.github.mytv.music.data.native.AudioQuality
import com.github.mytv.music.data.native.PlayableStream
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import mockwebserver3.MockResponse
import mockwebserver3.MockWebServer
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger

/**
 * 覆盖本次 Apple Music 播放切换架构重构的各核心组件与全部硬不变量：
 * - [AppleSegmentPrebuffer]：≤192KB 上限、≤2 首上限、内存+上游无缝拼接、`PlaybackCachePolicy.enabled == false` 0 落盘；
 * - [AppleDrmSessionPool]：`SchemeData` 与 `HlsPlaylistParser` 一致、槽位淘汰、错误自清理、换主 looper 解绑、prepare/release 1:1 平衡；
 * - [QueuePrefetcher]：脱离 crossfade 独立工作、严格并发 = 1（先下后上）、250ms 防抖、单曲循环跳过、队列变更作废；
 * - [VisibleListWarmer]：400ms 停稳防抖、单批 ≤5、每分钟 ≤12、并发 ≤2、前台让路；
 * - [SourceResolver]：Apple 30 分钟 TTL vs 其他平台 3 分钟 TTL、本地文件存在校验、SingleFlight 合并与取消隔离；
 * - [PlaybackLatencyTracer]：各阶段耗时与 `PlaybackPerf` 摘要输出。
 */
@RunWith(RobolectricTestRunner::class)
@androidx.annotation.OptIn(UnstableApi::class)
class ApplePlaybackPerfComponentsTest {

    private lateinit var tempDir: File

    @Before
    fun setUp() {
        AppLog.clear()
        PlaybackCachePolicy.update(true)
        PlaybackLatencyTracer.resetForTest()
        tempDir = Files.createTempDirectory("apple-perf-unit").toFile()
    }

    @After
    fun tearDown() {
        PlaybackCachePolicy.update(true)
        PlaybackLatencyTracer.resetForTest()
        tempDir.deleteRecursively()
    }

    // ---------- 1. AppleSegmentPrebuffer & PlaybackCachePolicy ----------

    @Test
    fun `segment prebuffer caps tracks and bytes and stitches upstream tail seamlessly`() = runBlocking {
        val fullSegment = ByteArray(260 * 1024) { ((it * 17 + 3) and 0xFF).toByte() }
        val prebuffer = AppleSegmentPrebuffer(maxTracks = 2, maxBytesPerTrack = 64 * 1024)
        val uri = "https://aod.itunes.apple.com/v4/test/seg.mp4"
        prebuffer.putForTest(
            trackKey = "apple:1",
            uri = uri,
            offset = 1000L,
            bytes = fullSegment.copyOfRange(0, 64 * 1024),
            totalSegmentLength = fullSegment.size.toLong(),
            complete = false,
        )
        // 放入第 2、3 首验证严格淘汰只留最多 2 首
        prebuffer.putForTest("apple:2", "https://aod.itunes.apple.com/v4/test/2.mp4", 0L, ByteArray(1024))
        prebuffer.putForTest("apple:3", "https://aod.itunes.apple.com/v4/test/3.mp4", 0L, ByteArray(1024))
        assertEquals(2, prebuffer.cachedCount())
        assertFalse("最早的第 1 首应被淘汰", prebuffer.hasTrack("apple:1"))

        // 重新放回第 1 首，验证内存前缀 + 上游尾部无缝拼接
        prebuffer.putForTest(
            trackKey = "apple:1",
            uri = uri,
            offset = 1000L,
            bytes = fullSegment.copyOfRange(0, 64 * 1024),
            totalSegmentLength = fullSegment.size.toLong(),
            complete = false,
        )
        val upstreamOpened = AtomicInteger(0)
        val upstreamOffset = AtomicInteger(-1)
        val fakeUpstream = DataSource.Factory {
            object : DataSource {
                private var pos = 0
                private var remaining = 0
                override fun addTransferListener(transferListener: TransferListener) = Unit
                override fun open(dataSpec: DataSpec): Long {
                    upstreamOpened.incrementAndGet()
                    upstreamOffset.set(dataSpec.position.toInt())
                    pos = (dataSpec.position - 1000L).toInt()
                    remaining = if (dataSpec.length == C.LENGTH_UNSET.toLong()) fullSegment.size - pos else dataSpec.length.toInt()
                    return remaining.toLong()
                }
                override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
                    if (remaining <= 0) return C.RESULT_END_OF_INPUT
                    val n = minOf(length, remaining)
                    System.arraycopy(fullSegment, pos, buffer, offset, n)
                    pos += n
                    remaining -= n
                    return n
                }
                override fun getUri(): Uri = Uri.parse(uri)
                override fun close() = Unit
            }
        }

        val ds = prebuffer.wrapFactory(fakeUpstream).createDataSource()
        ds.open(DataSpec.Builder().setUri(Uri.parse(uri)).setPosition(1000L).setLength(fullSegment.size.toLong()).build())
        // 先读 32KB：必须 100% 走内存，不打开上游
        val head = ByteArray(32 * 1024)
        readAll(ds, head)
        assertEquals("读取预缓冲区间内不应触碰上游", 0, upstreamOpened.get())
        assertArrayEquals(fullSegment.copyOfRange(0, 32 * 1024), head)

        // 继续读完剩余全部字节：跨过 64KB 边界后自动从 1000 + 64KB 打开上游续读
        val rest = ByteArray(fullSegment.size - head.size)
        readAll(ds, rest)
        ds.close()
        assertEquals(1, upstreamOpened.get())
        assertEquals(1000 + 64 * 1024, upstreamOffset.get())
        assertArrayEquals(fullSegment, head + rest)
    }

    @Test
    fun `disabled PlaybackCachePolicy bypasses disk cache while still hitting RAM prebuffer`() {
        PlaybackCachePolicy.update(false)
        val uri = "https://aod.itunes.apple.com/v4/nocache/seg.mp4"
        val data = ByteArray(8192) { (it and 0xFF).toByte() }
        val prebuffer = AppleSegmentPrebuffer()
        prebuffer.putForTest("apple:99", uri, 0L, data, totalSegmentLength = data.size.toLong(), complete = true)

        val diskCacheTouched = AtomicInteger(0)
        val networkTouched = AtomicInteger(0)
        val fakeDiskCache = DataSource.Factory {
            object : DataSource {
                override fun addTransferListener(transferListener: TransferListener) = Unit
                override fun open(dataSpec: DataSpec): Long {
                    diskCacheTouched.incrementAndGet()
                    throw AssertionError("PlaybackCachePolicy 关闭时绝不允许触碰磁盘缓存")
                }
                override fun read(buffer: ByteArray, offset: Int, length: Int): Int = C.RESULT_END_OF_INPUT
                override fun getUri(): Uri? = null
                override fun close() = Unit
            }
        }
        val fakeNetwork = DataSource.Factory {
            object : DataSource {
                override fun addTransferListener(transferListener: TransferListener) = Unit
                override fun open(dataSpec: DataSpec): Long {
                    networkTouched.incrementAndGet()
                    return 0L
                }
                override fun read(buffer: ByteArray, offset: Int, length: Int): Int = C.RESULT_END_OF_INPUT
                override fun getUri(): Uri? = null
                override fun close() = Unit
            }
        }

        val liveBypass = LiveBypassDataSourceFactory(
            cached = fakeDiskCache,
            direct = prebuffer.wrapFactory(fakeNetwork),
            isLive = { false },
            cacheEnabled = { PlaybackCachePolicy.enabled },
        )
        val ds = liveBypass.createDataSource()
        ds.open(DataSpec.Builder().setUri(Uri.parse(uri)).setPosition(0L).setLength(data.size.toLong()).build())
        val out = ByteArray(data.size)
        readAll(ds, out)
        ds.close()

        assertArrayEquals(data, out)
        assertEquals("关闭播放缓存时磁盘缓存触碰次数必须为 0", 0, diskCacheTouched.get())
        assertEquals("命中完整内存预缓冲时网络请求次数必须为 0", 0, networkTouched.get())
    }

    @Test
    fun `first segment extractor parses rewritten dual key and single key apple playlists`() {
        val raw = checkNotNull(javaClass.getResourceAsStream("/apple_neon_media.m3u8")).bufferedReader().use { it.readText() }
        val rewritten = AppleHlsRewrite.rewrite(raw, "https://aod.itunes.apple.com/v4/x/media.m3u8")
        val split = AppleHlsRewrite.splitAtSecondKeyBlock(rewritten)
        val introTarget = AppleHlsFirstSegment.extract(split.intro!!)
        assertNotNull(introTarget)
        assertEquals("https://aod.itunes.apple.com/v4/x/P1516389482_A6820428730_audio_en_gr256_mp4a-40-2_m.mp4", introTarget!!.uri)
        assertEquals(1127L, introTarget.offset)
        assertEquals(485_745L, introTarget.length)
    }

    @Test
    fun `prebuffer clamps oversized server response to maxBytesPerTrack`() = runBlocking {
        val server = MockWebServer()
        val bigPayload = ByteArray(300 * 1024) { 42 }
        server.enqueue(MockResponse.Builder().code(206).body(Buffer().write(bigPayload)).build())
        server.start()
        try {
            val prebuffer = AppleSegmentPrebuffer(maxTracks = 2, maxBytesPerTrack = 192 * 1024)
            val target = AppleHlsFirstSegment.Target(server.url("/seg.mp4").toString(), 0L, 500_000L)
            assertTrue(prebuffer.prebuffer("apple:big", target))
            assertEquals(192 * 1024, prebuffer.totalCachedBytes())
        } finally {
            server.close()
        }
    }

    @Test
    fun `prebuffer rejects 200 OK on nonzero Range offset so full song is never downloaded or corrupted`() = runBlocking {
        val server = MockWebServer()
        val wholeSong = ByteArray(256 * 1024) { 9 }
        server.enqueue(MockResponse.Builder().code(200).body(Buffer().write(wholeSong)).build())
        server.start()
        try {
            val prebuffer = AppleSegmentPrebuffer(maxTracks = 2, maxBytesPerTrack = 64 * 1024)
            val target = AppleHlsFirstSegment.Target(server.url("/song.mp4").toString(), 1127L, 485_745L)
            assertFalse("非零偏移收到 200 OK 必须放弃缓存，绝不把 0 偏移字节误当成 1127 偏移", prebuffer.prebuffer("apple:bad200", target))
            assertEquals(0, prebuffer.cachedCount())
        } finally {
            server.close()
        }
    }

    @Test
    fun `prebuffer handles exact boundary 416 on unbounded segment as clean EOF`() {
        val exact = ByteArray(4096) { (it and 0xFF).toByte() }
        val uri = "https://aod.itunes.apple.com/v4/exact/seg.mp4"
        val prebuffer = AppleSegmentPrebuffer(maxTracks = 2, maxBytesPerTrack = 4096)
        prebuffer.putForTest("apple:exact", uri, 0L, exact, totalSegmentLength = C.LENGTH_UNSET.toLong(), complete = false)

        val throwingUpstream = DataSource.Factory {
            object : DataSource {
                override fun addTransferListener(transferListener: TransferListener) = Unit
                override fun open(dataSpec: DataSpec): Long {
                    throw androidx.media3.datasource.HttpDataSource.InvalidResponseCodeException(
                        416,
                        "Range Not Satisfiable",
                        null,
                        emptyMap(),
                        dataSpec,
                        ByteArray(0),
                    )
                }
                override fun read(buffer: ByteArray, offset: Int, length: Int): Int = C.RESULT_END_OF_INPUT
                override fun getUri(): Uri = Uri.parse(uri)
                override fun close() = Unit
            }
        }
        val ds = prebuffer.wrapFactory(throwingUpstream).createDataSource()
        ds.open(DataSpec.Builder().setUri(Uri.parse(uri)).setPosition(0L).setLength(C.LENGTH_UNSET.toLong()).build())
        val out = ByteArray(4096)
        readAll(ds, out)
        assertEquals("超过精确边界收到 416 应视作干净 EOF 而非崩溃", C.RESULT_END_OF_INPUT, ds.read(ByteArray(16), 0, 16))
        ds.close()
        assertArrayEquals(exact, out)
    }

    // ---------- 2. AppleDrmSessionPool ----------

    @Test
    fun `drm session pool matches HlsPlaylistParser SchemeData, enforces cap, cleans errors, and balances prepare release`() {
        val created = mutableListOf<FakeDrmSessionManager>()
        val pool = AppleDrmSessionPool(
            cookieProvider = { "media-user-token=TOK" },
            maxManagers = 8,
            maxPreacquiredSlots = 2,
            managerFactory = { FakeDrmSessionManager().also(created::add) },
            postToLooper = { _, r -> r.run() },
        )
        val looper = Looper.getMainLooper()
        pool.bindPlaybackLooper(looper)

        val pssh = AppleHlsManifest.defaultWidevineKeyUri()
        val format = checkNotNull(AppleDrmSessionPool.buildWidevineFormat(pssh))
        val schemeData = format.drmInitData!!.get(0)
        assertEquals(C.WIDEVINE_UUID, schemeData.uuid)
        assertEquals(MimeTypes.VIDEO_MP4, schemeData.mimeType)
        assertArrayEquals(
            AppleHlsManifest.decodeBase64(pssh.substringAfter("base64,")),
            schemeData.data,
        )

        // 预授权第 1、2、3 首：上限 2 槽位，第 3 首触发淘汰第 1 首且 prepare/release 严格 1:1 平衡
        assertTrue(pool.preacquire("apple:1", "1", pssh))
        assertTrue(pool.preacquire("apple:2", "2", pssh))
        assertEquals(2, pool.preacquiredCount())
        assertTrue(pool.preacquire("apple:3", "3", pssh))
        assertEquals(2, pool.preacquiredCount())
        assertEquals("被淘汰的第 1 首必须释放预授权引用", 1, created[0].refReleased)
        assertEquals("被淘汰的第 1 首 prepare/release 必须配平", created[0].preparedCount, created[0].releasedCount)

        // 预授权失败：自动清理槽位并配平 release，不留脏会话
        created[1].fireError(RuntimeException("network down"))
        Shadows.shadowOf(looper).idle()
        assertEquals(1, pool.preacquiredCount())
        assertEquals(1, created[1].refReleased)
        assertEquals(created[1].preparedCount, created[1].releasedCount)

        // 其他播放器（例如交叉淡化副播放器，looper 不同或为 null）绝不复用主池实例
        val uri3 = AppleWidevineDrmCallback.licenseUri("3", pssh)
        val unpooled = pool.getOrCreateFor(null, uri3)
        assertTrue("不同 looper 必须拿到独立未入池 DRM 管理器", unpooled !== created[2])

        // clearAll 清空预授权与管理器池但保留 looper 绑定（退出登录 / 切网场景）
        pool.clearAll()
        assertEquals(0, pool.preacquiredCount())
        assertEquals(created[2].preparedCount, created[2].releasedCount)
        assertTrue("clearAll 后仍应保持 looper 绑定可供重新登录预授权", pool.preacquire("apple:4", "4", pssh))

        // 全部释放（服务销毁）
        pool.releaseAll()
        assertEquals(0, pool.preacquiredCount())
    }

    // ---------- 3. QueuePrefetcher ----------

    @Test
    fun `queue prefetcher runs sequentially next then prev with debounce and respects repeat one and invalidation`() = runTest {
        // 边界下标计算验证
        assertTrue(
            "单曲循环不应预取相邻曲",
            QueuePrefetcher.adjacentTargets(5, 2, 3, 1, Player.REPEAT_MODE_ONE).isEmpty(),
        )
        assertEquals(
            listOf(QueuePrefetcher.Role.Next to 0, QueuePrefetcher.Role.Prev to 3),
            QueuePrefetcher.adjacentTargets(5, 4, C.INDEX_UNSET, 3, Player.REPEAT_MODE_ALL),
        )
        assertEquals(
            "2 首队列下一首与上一首指向同一首时应去重",
            listOf(QueuePrefetcher.Role.Next to 1),
            QueuePrefetcher.adjacentTargets(2, 0, 1, 1, Player.REPEAT_MODE_ALL),
        )

        val revision = PrefetchRevision()
        val order = mutableListOf<String>()
        val activeConcurrency = AtomicInteger(0)
        val maxObservedConcurrency = AtomicInteger(0)
        val retained = mutableListOf<Set<String>>()

        val prefetcher = QueuePrefetcher(
            scope = this,
            revision = revision,
            debounceMs = 250L,
            retryBackoffMs = 4_000L,
            clock = { testScheduler.currentTime },
            onRetainKeys = { retained += it },
            prepareTarget = { target, _ ->
                val cur = activeConcurrency.incrementAndGet()
                maxObservedConcurrency.updateAndGet { maxOf(it, cur) }
                order += "${target.role}:${target.songKey}"
                delay(100L)
                activeConcurrency.decrementAndGet()
                true
            },
        )

        // 快速连切两次：第 1 次在 250ms 防抖内被取消，只执行最终计划
        prefetcher.schedule(
            QueuePrefetcher.Plan(
                queueId = 1,
                currentKey = "apple:0",
                targets = listOf(QueuePrefetcher.Target(1, "t1", "apple:1", false, QueuePrefetcher.Role.Next)),
            ),
        )
        advanceTimeBy(100L)
        prefetcher.schedule(
            QueuePrefetcher.Plan(
                queueId = 1,
                currentKey = "apple:1",
                targets = listOf(
                    QueuePrefetcher.Target(2, "t2", "apple:2", false, QueuePrefetcher.Role.Next),
                    QueuePrefetcher.Target(0, "t0", "apple:0", true, QueuePrefetcher.Role.Prev),
                ),
            ),
        )
        advanceTimeBy(500L)
        runCurrent()

        assertEquals(listOf("Next:apple:2", "Prev:apple:0"), order)
        assertEquals("队列预取最大并发必须严格 = 1", 1, maxObservedConcurrency.get())
        assertEquals(setOf("apple:1", "apple:2", "apple:0"), retained.last())

        // 队列作废立刻释放预备并推进代次
        val before = revision.snapshot()
        prefetcher.invalidate(clearPreloads = true)
        assertFalse(revision.isCurrent(before))
        assertEquals(emptySet<String>(), retained.last())

        // 当 Next 失败处于退避期时，重复 schedule 不得反复重跑已完成的 Prev
        val calls = mutableListOf<String>()
        val backoffPrefetcher = QueuePrefetcher(
            scope = this,
            revision = PrefetchRevision(),
            debounceMs = 250L,
            retryBackoffMs = 4_000L,
            clock = { testScheduler.currentTime },
            prepareTarget = { target, _ ->
                calls += "${target.role}:${target.songKey}"
                target.role == QueuePrefetcher.Role.Prev
            },
        )
        val plan = QueuePrefetcher.Plan(
            queueId = 2,
            currentKey = "apple:1",
            targets = listOf(
                QueuePrefetcher.Target(2, "t2", "apple:2", false, QueuePrefetcher.Role.Next),
                QueuePrefetcher.Target(0, "t0", "apple:0", true, QueuePrefetcher.Role.Prev),
            ),
        )
        backoffPrefetcher.schedule(plan)
        advanceTimeBy(300L)
        runCurrent()
        assertEquals(listOf("Next:apple:2", "Prev:apple:0"), calls)

        // 退避期内再次 schedule：不得重跑 Next，更不得重跑已完成的 Prev
        repeat(5) {
            backoffPrefetcher.schedule(plan)
            advanceTimeBy(300L)
            runCurrent()
        }
        assertEquals("退避期内不应空转重跑已完成的 Prev", listOf("Next:apple:2", "Prev:apple:0"), calls)
    }

    // ---------- 4. VisibleListWarmer ----------

    @Test
    fun `visible list warmer enforces debounce, batch cap, rate cap, concurrency cap, and foreground yield`() = runTest {
        val warmedIds = mutableListOf<String>()
        val inFlight = AtomicInteger(0)
        val maxInFlight = AtomicInteger(0)
        var foregroundBusy = false
        var listEnteredCalls = 0

        val warmer = VisibleListWarmer(
            scope = this,
            isEnabled = { true },
            isForegroundBusy = { foregroundBusy },
            isAlreadyCached = { false },
            onAppleListEntered = { listEnteredCalls++ },
            warmSong = { song ->
                val cur = inFlight.incrementAndGet()
                maxInFlight.updateAndGet { maxOf(it, cur) }
                delay(50L)
                warmedIds += song.id
                inFlight.decrementAndGet()
                true
            },
            debounceMs = 400L,
            maxSongsPerBatch = 5,
            maxConcurrency = 2,
            maxSongsPerMinute = 7,
            clock = { testScheduler.currentTime },
        )

        fun appleSong(id: String, withHls: Boolean = true) = Song(
            id = id,
            name = "S$id",
            source = "apple",
            extra = if (withHls) mapOf(AppleProvider.EXTRA_APPLE_HLS to "https://aod.itunes.apple.com/$id.m3u8") else emptyMap(),
        )

        // 混入非 Apple、缺 apple_hls 与 8 首 Apple 曲：仅预备前 5 首合法曲
        val batch1 = listOf(
            Song(id = "n1", name = "NetEase", source = "netease"),
            appleSong("no-hls", withHls = false),
        ) + (1..8).map { appleSong("a$it") }

        warmer.onSongsVisible(batch1)
        assertEquals(1, listEnteredCalls)
        advanceTimeBy(600L)
        runCurrent()
        assertEquals(5, warmedIds.size)
        assertTrue("并发上限必须 <= 2，实测=${maxInFlight.get()}", maxInFlight.get() <= 2)

        // 同分钟内再进第二批 5 首：受全局每分钟 7 首上限限制，最多再预备 2 首
        warmer.onSongsVisible((10..15).map { appleSong("b$it") })
        advanceTimeBy(600L)
        runCurrent()
        assertEquals("每分钟滑动窗口上限 7 首", 7, warmedIds.size)

        // 前台正在起播时自动让路
        advanceTimeBy(61_000L)
        foregroundBusy = true
        warmer.onSongsVisible((20..25).map { appleSong("c$it") })
        advanceTimeBy(600L)
        runCurrent()
        assertEquals("前台忙碌时不得发起预备", 7, warmedIds.size)
    }

    // ---------- 5. SourceResolver Apple 30m TTL, File Validation, & SingleFlight ----------

    @Test
    fun `source resolver uses 30m TTL for apple, 3m for others, validates local file, and coalesces in-flight calls`() = runBlocking {
        var nowMs = 1_000_000L
        val appleFile = File(tempDir, "apple-100.m3u8").apply { writeText("#EXTM3U\n#EXT-X-ENDLIST\n") }
        val calls = AtomicInteger(0)
        val gate = CompletableDeferred<Unit>()
        val repo = object : MusicRepository() {
            override suspend fun playableStream(song: Song, cookie: String, workDir: File, quality: AudioQuality): PlayableStream {
                val n = calls.incrementAndGet()
                if (song.id == "coalesce") gate.await()
                return if (song.source == "apple") {
                    PlayableStream(url = appleFile.toURI().toString(), ext = "m4a", bitrate = 256)
                } else {
                    PlayableStream(url = "https://example.com/n-$n.mp3", ext = "mp3", bitrate = 320)
                }
            }
        }
        val resolver = SourceResolver(
            repository = repo,
            cookies = { emptyMap() },
            settings = { AggregationSettings(enabledProviders = listOf("apple", "netease")) },
            workDir = { tempDir },
            clock = { nowMs },
        )

        val appleTrack = TrackMatcher.singleSource(Song(id = "100", name = "A", source = "apple"), "Apple Music", "apple")
        val neteaseTrack = TrackMatcher.singleSource(Song(id = "200", name = "N", source = "netease"), "网易云音乐", "netease")

        resolver.resolve(appleTrack, policy = SourcePolicy(priority = listOf("apple")))
        resolver.resolve(neteaseTrack, policy = SourcePolicy(priority = listOf("netease")))
        assertEquals(2, calls.get())

        // 10 分钟后：网易云（3 分钟 TTL）已过期重取，Apple（30 分钟 TTL）依然命中缓存
        nowMs += 10 * 60_000L
        resolver.resolve(appleTrack, policy = SourcePolicy(priority = listOf("apple")))
        assertEquals("Apple 10 分钟内必须命中缓存", 2, calls.get())
        resolver.resolve(neteaseTrack, policy = SourcePolicy(priority = listOf("netease")))
        assertEquals("非 Apple 平台 3 分钟后应照常过期重取", 3, calls.get())

        // 本地 m3u8 被系统清理后，Apple 缓存自动失效重取
        assertTrue(appleFile.delete())
        appleFile.writeText("")
        resolver.resolve(appleTrack, policy = SourcePolicy(priority = listOf("apple")))
        assertEquals("本地清单失效后必须重取", 4, calls.get())

        // 清单引用的本地 init.mp4 被删后，Apple 缓存同样自动失效重取
        val initFile = File(tempDir, "apple-100-init.mp4").apply { writeBytes(ByteArray(32) { 1 }) }
        appleFile.writeText("#EXTM3U\n#EXT-X-MAP:URI=\"${initFile.toURI()}\"\n#EXT-X-ENDLIST\n")
        resolver.resolve(appleTrack, policy = SourcePolicy(priority = listOf("apple")))
        assertEquals("init 存在时应命中缓存", 4, calls.get())
        assertTrue(initFile.delete())
        resolver.resolve(appleTrack, policy = SourcePolicy(priority = listOf("apple")))
        assertEquals("本地 init.mp4 缺失后必须重取", 5, calls.get())

        // SingleFlight 并发合并 + 后台取消不连累前台
        val coalescedTrack = TrackMatcher.singleSource(Song(id = "coalesce", name = "C", source = "netease"), "网易云音乐", "netease")
        val bg = async { resolver.resolve(coalescedTrack, policy = SourcePolicy(priority = listOf("netease"))) }
        val fg = async { resolver.resolve(coalescedTrack, policy = SourcePolicy(priority = listOf("netease"))) }
        while (calls.get() < 6) delay(5)
        bg.cancelAndJoin()
        gate.complete(Unit)
        val fgRes = fg.await()
        assertTrue("后台取消后前台必须拿到同一在途请求结果", fgRes is Resolution.Ready)
        assertEquals("两路并发只应发起 1 次真实取流", 6, calls.get())
    }

    // ---------- 6. PlaybackLatencyTracer ----------

    @Test
    fun `latency tracer records deterministic stages and logs PlaybackPerf summary`() {
        var t = 10_000L
        PlaybackLatencyTracer.resetForTest(customClock = { t })
        PlaybackLatencyTracer.begin("apple:42", PlaybackLatencyTracer.TriggerMode.NextSwitch)
        t += 1L
        PlaybackLatencyTracer.markResolveDone("apple:42", path = "prefetched", cacheHit = true)
        t += 2L
        PlaybackLatencyTracer.markDrmReady("42", preacquiredHit = true, securityLevel = "L3")
        t += 1L
        PlaybackLatencyTracer.markFirstSegment("apple:42", PlaybackLatencyTracer.SegmentSource.RamPrebuffer, 0L)
        t += 14L
        PlaybackLatencyTracer.markPlayerReady("apple:42")
        t += 7L
        val snap = checkNotNull(PlaybackLatencyTracer.markFirstAudioFrame("apple:42"))

        assertEquals(25L, snap.totalMs)
        assertEquals(1L, snap.resolveDoneMs)
        assertEquals(3L, snap.drmDoneOffsetMs)
        assertTrue(snap.drmPreacquiredHit)
        assertEquals(PlaybackLatencyTracer.SegmentSource.RamPrebuffer, snap.firstSegmentSource)
        assertEquals(18L, snap.playerReadyOffsetMs)
        assertEquals(25L, snap.firstAudioOffsetMs)
        val summary = snap.formatSummary()
        assertTrue(summary, summary.contains("mode=next_switch total=25ms"))
        assertTrue(summary, summary.contains("ram_prebuffer"))
        assertTrue(AppLog.snapshot().any { it.tag == PlaybackLatencyTracer.TAG && it.message.contains("apple:42") })
    }

    private fun readAll(ds: DataSource, dest: ByteArray) {
        var off = 0
        while (off < dest.size) {
            val n = ds.read(dest, off, dest.size - off)
            assertTrue("unexpected EOF at $off/${dest.size}", n > 0)
            off += n
        }
    }

    private class FakeDrmSessionManager : DrmSessionManager {
        var preparedCount = 0
        var releasedCount = 0
        var refReleased = 0
        private var lastDispatcher: DrmSessionEventListener.EventDispatcher? = null

        fun fireError(error: Exception) {
            lastDispatcher?.drmSessionManagerError(error)
        }

        override fun setPlayer(playbackLooper: Looper, playerId: PlayerId) = Unit
        override fun prepare() {
            preparedCount++
        }
        override fun release() {
            releasedCount++
        }
        override fun preacquireSession(
            eventDispatcher: DrmSessionEventListener.EventDispatcher?,
            format: Format,
        ): DrmSessionManager.DrmSessionReference {
            lastDispatcher = eventDispatcher
            return DrmSessionManager.DrmSessionReference { refReleased++ }
        }
        override fun acquireSession(
            eventDispatcher: DrmSessionEventListener.EventDispatcher?,
            format: Format,
        ): DrmSession? = null
        override fun getCryptoType(format: Format): Int = C.CRYPTO_TYPE_FRAMEWORK
    }
}
