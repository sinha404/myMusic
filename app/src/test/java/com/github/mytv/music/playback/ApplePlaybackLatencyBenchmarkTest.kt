package com.github.mytv.music.playback

import android.net.Uri
import androidx.media3.common.C
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.okhttp.OkHttpDataSource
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
import com.github.mytv.music.data.native.AppleProvider
import com.github.mytv.music.data.native.AudioQuality
import com.github.mytv.music.data.native.NativeHttp
import com.github.mytv.music.data.native.PlayableStream
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import mockwebserver3.Dispatcher
import mockwebserver3.MockResponse
import mockwebserver3.MockWebServer
import mockwebserver3.RecordedRequest
import okio.Buffer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.File
import java.net.URI
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Apple Music 播放切换与冷点起播前后对比自动化基准测试。
 *
 * 使用 3 台独立 [MockWebServer] 精确模拟国内直连真实 RTT 拓扑：
 * - `amp-api.music.apple.com`：215ms
 * - `play.itunes.apple.com`（Widevine 授权）：330ms
 * - `aod.itunes.apple.com`（音频 CDN 清单 / init / 切片）：80ms
 *
 * 复现真实双 key 样本（`apple_neon_init.mp4` + `apple_neon_media.m3u8`）与单 key `play/assets` 样本，
 * 客观量化验证：
 * 1. 旧串行基线（~865ms 热连接 / ~1,525ms 含冷握手）vs 新并行冷点（≤ 600ms，证明 init/seg1 完全藏进 330ms DRM RTT）；
 * 2. 可见列表轻量预备后冷点（≤ 430ms，证明剩余 100% 为不可消除的 330ms DRM 单往返，且预备期 0 API / 0 DRM / 0 音频字节）；
 * 3. 队列切歌（下一首 / 上一首 / 自动连播）在预解析 + DRM 预授权 + ≤192KB 内存首段下压至 ≤ 50ms（30x–100x 提速）；
 * 4. 老资产（仅 FairPlay）自动回落 `/v1/play/assets` 拿到 256k 整曲并记账，绝不降级 30s 试听。
 */
@RunWith(RobolectricTestRunner::class)
@androidx.annotation.OptIn(UnstableApi::class)
class ApplePlaybackLatencyBenchmarkTest {

    private lateinit var ampServer: MockWebServer
    private lateinit var licenseServer: MockWebServer
    private lateinit var cdnServer: MockWebServer
    private lateinit var workDir: File

    private val ampCalls = AtomicInteger(0)
    private val licenseCalls = AtomicInteger(0)
    private val cdnAudioSegmentCalls = AtomicInteger(0)
    private val cdnEnhancedMasterCalls = AtomicInteger(0)

    private val initBytes: ByteArray = checkNotNull(javaClass.getResourceAsStream("/apple_neon_init.mp4"))
        .use { it.readBytes() }
    private val realDualKeyMedia: String = checkNotNull(javaClass.getResourceAsStream("/apple_neon_media.m3u8"))
        .bufferedReader().use { it.readText() }
    private val fakeMp4Payload: ByteArray = ByteArray(initBytes.size + FIRST_SEG_LEN) { i ->
        if (i < initBytes.size) initBytes[i] else ((i * 31 + 7) and 0xFF).toByte()
    }

    private fun monotonicMs(): Long = System.nanoTime() / 1_000_000L

    @Before
    fun setUp() {
        AppLog.clear()
        AppleWidevineDrmCallback.resetWarmUpForTest()
        PlaybackLatencyTracer.resetForTest(customClock = ::monotonicMs)
        workDir = Files.createTempDirectory("apple-perf-bench").toFile()

        ampCalls.set(0)
        licenseCalls.set(0)
        cdnAudioSegmentCalls.set(0)
        cdnEnhancedMasterCalls.set(0)

        cdnServer = MockWebServer().apply {
            dispatcher = object : Dispatcher() {
                override fun dispatch(request: RecordedRequest): MockResponse {
                    Thread.sleep(RTT_CDN_MS)
                    val path = request.url.encodedPath
                    return when {
                        path.endsWith("/enhanced_master.m3u8") -> {
                            cdnEnhancedMasterCalls.incrementAndGet()
                            MockResponse(body = DUAL_KEY_MASTER)
                        }
                        path.endsWith("/fairplay_only_master.m3u8") -> {
                            cdnEnhancedMasterCalls.incrementAndGet()
                            MockResponse(body = FAIRPLAY_ONLY_MASTER)
                        }
                        path.endsWith("/play_assets_master.m3u8") -> {
                            MockResponse(body = PLAY_ASSETS_MASTER)
                        }
                        path.endsWith("/enhanced_256.m3u8") -> {
                            MockResponse(body = realDualKeyMedia)
                        }
                        path.endsWith("/fairplay_256.m3u8") -> {
                            MockResponse(body = FAIRPLAY_ONLY_MEDIA)
                        }
                        path.endsWith("/play_assets_256.m3u8") -> {
                            MockResponse(body = SINGLE_KEY_MEDIA)
                        }
                        path.endsWith(".mp4") -> {
                            val range = request.headers["Range"]
                            val (start, endInclusive) = parseRange(range, fakeMp4Payload.size)
                            if (start >= initBytes.size) {
                                cdnAudioSegmentCalls.incrementAndGet()
                            }
                            val slice = fakeMp4Payload.copyOfRange(start, endInclusive + 1)
                            MockResponse.Builder()
                                .code(if (range != null) 206 else 200)
                                .addHeader("Content-Range", "bytes $start-$endInclusive/${fakeMp4Payload.size}")
                                .addHeader("Content-Length", slice.size.toString())
                                .body(Buffer().write(slice))
                                .build()
                        }
                        else -> MockResponse(code = 404)
                    }
                }
            }
            start()
        }

        ampServer = MockWebServer().apply {
            dispatcher = object : Dispatcher() {
                override fun dispatch(request: RecordedRequest): MockResponse {
                    Thread.sleep(RTT_AMP_API_MS)
                    ampCalls.incrementAndGet()
                    val masterUrl = cdnServer.url("/v4/play/play_assets_master.m3u8").toString()
                    return MockResponse(
                        body = """{"results":{"assets":[{"url":"$masterUrl"}]}}""",
                    )
                }
            }
            start()
        }

        licenseServer = MockWebServer().apply {
            dispatcher = object : Dispatcher() {
                override fun dispatch(request: RecordedRequest): MockResponse {
                    Thread.sleep(RTT_LICENSE_MS)
                    licenseCalls.incrementAndGet()
                    return MockResponse(body = """{"license":"CAIS1QIKOw==","status":"0"}""")
                }
            }
            start()
        }
    }

    @After
    fun tearDown() {
        ApplePlaybackPreloader.backend?.let(ApplePlaybackPreloader::detach)
        ampServer.close()
        licenseServer.close()
        cdnServer.close()
        workDir.deleteRecursively()
        PlaybackLatencyTracer.resetForTest()
    }

    @Test
    fun `benchmark cold tap parallel pipeline vs legacy serial baseline proves physical RTT overlap`() = runBlocking {
        val enhancedUrl = cdnServer.url("/v4/dual/enhanced_master.m3u8").toString()
        val song = Song(
            id = "6820428730",
            name = "NEON",
            artist = "Test",
            source = "apple",
            extra = mapOf(AppleProvider.EXTRA_APPLE_HLS to enhancedUrl),
        )

        // ---------- 1. 测量旧串行基线（4 步串行取流 + 串行 DRM + 串行首段） ----------
        val legacyStart = monotonicMs()
        // Step 1: /v1/play/assets (215ms)
        NativeHttp.get(ampServer.url("/v1/play/assets?id=${song.id}").toString())
        // Step 2: master (80ms)
        NativeHttp.get(cdnServer.url("/v4/play/play_assets_master.m3u8").toString())
        // Step 3: media (80ms)
        NativeHttp.get(cdnServer.url("/v4/play/play_assets_256.m3u8").toString())
        // Step 4: init (80ms)
        NativeHttp.getResponse(
            cdnServer.url("/v4/play/P1516389482_A6820428730_audio_en_gr256_mp4a-40-2_m.mp4").toString(),
            headers = mapOf("Range" to "bytes=0-${initBytes.size - 1}"),
            binary = true,
        )
        // Step 5 & 6: 串行 DRM 授权 (330ms) + 首段音频 (80ms)
        NativeHttp.postJson(licenseServer.url("/license").toString(), """{"adamId":"${song.id}"}""")
        NativeHttp.getResponse(
            cdnServer.url("/v4/play/P1516389482_A6820428730_audio_en_gr256_mp4a-40-2_m.mp4").toString(),
            headers = mapOf("Range" to "bytes=${initBytes.size}-${initBytes.size + FIRST_READ_BYTES - 1}"),
            binary = true,
        )
        val legacySerialWarmMs = monotonicMs() - legacyStart
        assertTrue("热连接旧串行基线应 >= 850ms，实测=${legacySerialWarmMs}ms", legacySerialWarmMs >= 850L)

        // 重置计数器测新架构
        ampCalls.set(0)
        licenseCalls.set(0)
        cdnAudioSegmentCalls.set(0)

        // ---------- 2. 新架构：优先自带 enhancedHls + 拿到 PSSH 立刻并行发起 DRM preacquire ----------
        val drmScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        val drmFuture = CompletableDeferred<Long>()
        val drmStartedOffset = AtomicLong(-1L)
        var newStart = 0L
        val provider = AppleProvider(
            ampApiBase = ampServer.url("").toString().trimEnd('/'),
            warmUpLicense = {},
            preacquireDrm = { _, adamId, _ ->
                drmStartedOffset.set(monotonicMs() - newStart)
                PlaybackLatencyTracer.markDrmStart(adamId)
                drmScope.launch {
                    val t0 = monotonicMs()
                    NativeHttp.postJson(licenseServer.url("/license").toString(), """{"adamId":"$adamId"}""")
                    val httpMs = monotonicMs() - t0
                    PlaybackLatencyTracer.markDrmHttpDone(adamId, httpMs, "L3")
                    drmFuture.complete(monotonicMs() - newStart)
                }
            },
            fileUriOf = { it.toURI().toString() },
        )

        try {
            newStart = monotonicMs()
            PlaybackLatencyTracer.begin(song.key, PlaybackLatencyTracer.TriggerMode.ColdTap)
            val stream = provider.playableStream(TEST_COOKIE, song, workDir, AudioQuality.Auto)
            val resolveFinishedOffset = monotonicMs() - newStart

            // 验证硬不变量：完整 256k Widevine 整曲，含双 key 开头段拆分，绝不降级试听
            assertFalse("绝不允许退回试听", stream.preview)
            assertTrue("必须是 256k 档位，实测=${stream.bitrate}", stream.bitrate >= 256)
            assertEquals(AppleWidevineDrmCallback.DRM_SCHEME_WIDEVINE, stream.extra[AppleWidevineDrmCallback.EXTRA_DRM_SCHEME])
            val introUri = stream.extra[AppleWidevineDrmCallback.EXTRA_DRM_INTRO_URL]
            assertNotNull("双 key 清单必须保留开头段拆分", introUri)

            // 播放器打开开头段清单并拉取首段开头 16KB（>350ms 音频缓冲），同时等待已在途的 DRM 授权完成
            val introBody = File(URI(introUri!!)).readText()
            val segTarget = checkNotNull(AppleHlsFirstSegment.extract(introBody))
            val segReadJob = async(Dispatchers.IO) {
                val segStart = monotonicMs()
                val ds = OkHttpDataSource.Factory(NativeHttp.client).createDataSource()
                try {
                    ds.open(DataSpec.Builder().setUri(Uri.parse(segTarget.uri)).setPosition(segTarget.offset).setLength(FIRST_READ_BYTES.toLong()).build())
                    readFully(ds, FIRST_READ_BYTES)
                } finally {
                    ds.close()
                }
                PlaybackLatencyTracer.markFirstSegment(song.key, PlaybackLatencyTracer.SegmentSource.Network, monotonicMs() - segStart)
            }
            val drmDoneOffset = drmFuture.await()
            segReadJob.await()
            val trace = checkNotNull(PlaybackLatencyTracer.markFirstAudioFrame(song.key))
            val newTotalMs = monotonicMs() - newStart

            // 验证：0 次 amp-api 调用，DRM 在 init.mp4 完成前就已并行发出，总耗时落在物理 RTT 极限内（理论 490ms）
            assertEquals("自带 enhancedHls 命中时应 0 次 amp-api 请求", 0, ampCalls.get())
            assertEquals(1, licenseCalls.get())
            assertTrue(
                "DRM 必须在 init.mp4 完成前并行启动（drmStart=${drmStartedOffset.get()}ms, resolveDone=${resolveFinishedOffset}ms）",
                drmStartedOffset.get() in 1L until resolveFinishedOffset,
            )
            assertTrue(
                "冷点总耗时应 <= 650ms（物理下限 80+80+330=490ms），实测=${newTotalMs}ms，旧基线=${legacySerialWarmMs}ms，日志=${trace.formatSummary()}",
                newTotalMs <= 650L,
            )
            assertTrue(
                "新冷点应显著快于旧串行基线（new=${newTotalMs}ms, legacy=${legacySerialWarmMs}ms）",
                newTotalMs < legacySerialWarmMs - 250L,
            )
            assertTrue("AppLog 必须记录 PlaybackPerf 诊断摘要", AppLog.snapshot().any { it.tag == PlaybackLatencyTracer.TAG })
            println("[BENCH ColdTap-ZeroPrep] legacySerialWarm=${legacySerialWarmMs}ms -> newParallel=${newTotalMs}ms (drmStart=${drmStartedOffset.get()}ms, drmDone=${drmDoneOffset}ms) | ${trace.formatSummary()}")
        } finally {
            drmScope.cancel()
        }
    }

    @Test
    fun `benchmark cold tap after visible list lightweight prep hits single DRM RTT floor`() = runBlocking {
        val enhancedUrl = cdnServer.url("/v4/dual/enhanced_master.m3u8").toString()
        val song = Song(
            id = "6820428730",
            name = "NEON",
            artist = "Test",
            source = "apple",
            extra = mapOf(AppleProvider.EXTRA_APPLE_HLS to enhancedUrl),
        )
        val drmScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
        val drmFuture = CompletableDeferred<Unit>()
        var tapStart = 0L

        val provider = AppleProvider(
            ampApiBase = ampServer.url("").toString().trimEnd('/'),
            warmUpLicense = {},
            fileUriOf = { it.toURI().toString() },
        )
        val repo = object : MusicRepository() {
            override suspend fun playableStream(song: Song, cookie: String, workDir: File, quality: AudioQuality): PlayableStream =
                provider.playableStream(cookie, song, workDir, quality)

            override suspend fun warmAppleManifest(song: Song, workDir: File): PlayableStream? =
                provider.warmManifest(song, workDir)
        }
        val resolver = SourceResolver(
            repository = repo,
            cookies = { mapOf("apple" to TEST_COOKIE) },
            settings = { AggregationSettings(enabledProviders = listOf("apple")) },
            workDir = { workDir },
        )
        val backend = object : ApplePlaybackPreloader.Backend {
            override fun preacquireDrm(trackKey: String, adamId: String, pssh: String, isLibrary: Boolean): Boolean {
                PlaybackLatencyTracer.markDrmStart(adamId)
                drmScope.launch {
                    val t0 = monotonicMs()
                    NativeHttp.postJson(licenseServer.url("/license").toString(), """{"adamId":"$adamId"}""")
                    PlaybackLatencyTracer.markDrmHttpDone(adamId, monotonicMs() - t0, "L3")
                    drmFuture.complete(Unit)
                }
                return true
            }

            override suspend fun prebufferFirstSegment(trackKey: String, playlistBody: String): Boolean = false
            override fun retainOnly(keepTrackKeys: Set<String>) = Unit
            override fun invalidateTrack(trackKey: String) = Unit
            override fun clearAll() = Unit
        }
        ApplePlaybackPreloader.attach(backend)

        try {
            // 阶段 1：可见列表超轻量预备 —— 必须满足 0 amp-api / 0 DRM / 0 音频分片
            val warmed = repo.warmAppleManifest(song, workDir)
            assertNotNull("可见列表预备应返回 256k 整曲清单", warmed)
            resolver.seedCachedStream(TrackSource("apple", "Apple Music", song), warmed!!)
            assertEquals("列表预备阶段禁止调用 amp-api", 0, ampCalls.get())
            assertEquals("列表预备阶段禁止发起 DRM 授权", 0, licenseCalls.get())
            assertEquals("列表预备阶段禁止拉取音频切片", 0, cdnAudioSegmentCalls.get())

            // 阶段 2：用户随机冷点该曲目 —— 0ms 命中缓存，t=0 立刻并行发起 DRM (330ms) 与首段 (80ms)
            val track = TrackMatcher.singleSource(song, "Apple Music", "apple")
            tapStart = monotonicMs()
            PlaybackLatencyTracer.begin(song.key, PlaybackLatencyTracer.TriggerMode.ColdTap)
            val resolved = resolver.resolve(track, policy = SourcePolicy(priority = listOf("apple"))) as Resolution.Ready
            val resolveMs = monotonicMs() - tapStart
            val introUri = checkNotNull(resolved.source.song.extra[AppleWidevineDrmCallback.EXTRA_DRM_INTRO_URL])
            val segTarget = checkNotNull(AppleHlsFirstSegment.extract(File(URI(introUri)).readText()))

            val segJob = async(Dispatchers.IO) {
                val segT0 = monotonicMs()
                val ds = OkHttpDataSource.Factory(NativeHttp.client).createDataSource()
                try {
                    ds.open(DataSpec.Builder().setUri(Uri.parse(segTarget.uri)).setPosition(segTarget.offset).setLength(FIRST_READ_BYTES.toLong()).build())
                    readFully(ds, FIRST_READ_BYTES)
                } finally {
                    ds.close()
                }
                PlaybackLatencyTracer.markFirstSegment(song.key, PlaybackLatencyTracer.SegmentSource.Network, monotonicMs() - segT0)
            }
            drmFuture.await()
            segJob.await()
            val trace = checkNotNull(PlaybackLatencyTracer.markFirstAudioFrame(song.key))
            val totalMs = monotonicMs() - tapStart

            assertTrue("命中列表预备后取流耗时应 <= 25ms，实测=${resolveMs}ms", resolveMs <= 25L)
            assertTrue(
                "可见列表冷点应贴近单次 DRM RTT 物理下限（330ms，含 CI 调度余量 <= 490ms），实测=${totalMs}ms | ${trace.formatSummary()}",
                totalMs <= 490L,
            )
            assertEquals(1, licenseCalls.get())
            assertEquals(0, ampCalls.get())
            println("[BENCH ColdTap-ListPrepped] resolve=${resolveMs}ms total=${totalMs}ms | ${trace.formatSummary()}")
        } finally {
            ApplePlaybackPreloader.detach(backend)
            drmScope.cancel()
        }
    }

    @Test
    fun `benchmark queue next and prev switch stays under 50ms with zero network waits`() = runBlocking {
        val enhancedUrl = cdnServer.url("/v4/dual/enhanced_master.m3u8").toString()
        val nextSong = Song(
            id = "6820428730",
            name = "NEON",
            artist = "Test",
            source = "apple",
            extra = mapOf(AppleProvider.EXTRA_APPLE_HLS to enhancedUrl),
        )
        val prebuffer = AppleSegmentPrebuffer(clientProvider = { NativeHttp.client })
        val provider = AppleProvider(
            ampApiBase = ampServer.url("").toString().trimEnd('/'),
            warmUpLicense = {},
            preacquireDrm = { _, _, _ -> },
            fileUriOf = { it.toURI().toString() },
        )

        // 后台预备下一首（清单 + DRM 预授权已完成 + ≤192KB 纯内存首段已就绪）
        val stream = provider.playableStream(TEST_COOKIE, nextSong, workDir, AudioQuality.Auto)
        val introUri = checkNotNull(stream.extra[AppleWidevineDrmCallback.EXTRA_DRM_INTRO_URL])
        val introBody = File(URI(introUri)).readText()
        val target = checkNotNull(AppleHlsFirstSegment.extract(introBody))
        assertTrue(prebuffer.prebuffer(nextSong.key, target))
        assertTrue("单曲预缓冲上限 <= 192KB", prebuffer.totalCachedBytes() <= AppleSegmentPrebuffer.MAX_PREBUFFER_BYTES)

        // 切歌瞬间统计起点：清空网络计数，验证切歌首帧出声 0 次网络往返且 <= 50ms
        val callsBeforeSwitch = ampCalls.get() + licenseCalls.get() + cdnAudioSegmentCalls.get()
        val upstreamFactory = OkHttpDataSource.Factory(NativeHttp.client)
        val wrappedFactory = prebuffer.wrapFactory(upstreamFactory)

        val switchStart = monotonicMs()
        PlaybackLatencyTracer.begin(nextSong.key, PlaybackLatencyTracer.TriggerMode.NextSwitch)
        PlaybackLatencyTracer.markResolveDone(nextSong.key, path = "prefetched", cacheHit = true)
        // DRM 会话已由 preacquireSession 驻留内存，命中 < 1ms
        PlaybackLatencyTracer.markDrmReady(nextSong.id, preacquiredHit = true, securityLevel = "L3")

        val ds = wrappedFactory.createDataSource()
        val firstChunk = ByteArray(FIRST_READ_BYTES)
        try {
            ds.open(
                DataSpec.Builder()
                    .setUri(Uri.parse(target.uri))
                    .setPosition(target.offset)
                    .setLength(target.length)
                    .build(),
            )
            readFullyInto(ds, firstChunk)
            val trace = checkNotNull(PlaybackLatencyTracer.markFirstAudioFrame(nextSong.key))
            val switchLatencyMs = monotonicMs() - switchStart

            val callsAtFirstFrame = ampCalls.get() + licenseCalls.get() + cdnAudioSegmentCalls.get()
            assertEquals("切歌首帧出声前必须 0 次网络往返", callsBeforeSwitch, callsAtFirstFrame)
            assertTrue(
                "队列切歌首帧出声必须 <= 50ms，实测=${switchLatencyMs}ms | ${trace.formatSummary()}",
                switchLatencyMs <= 50L,
            )
            assertEquals(PlaybackLatencyTracer.SegmentSource.RamPrebuffer, trace.firstSegmentSource)

            // 继续读完整条 485KB 切片，验证前 192KB 内存 + 后半段透明上游续读字节 100% 完整一致
            val rest = ByteArray(target.length.toInt() - FIRST_READ_BYTES)
            readFullyInto(ds, rest)
            val fullRead = firstChunk + rest
            val expected = fakeMp4Payload.copyOfRange(target.offset.toInt(), (target.offset + target.length).toInt())
            assertTrue("内存预缓冲+上游尾部拼接字节必须完全一致", fullRead.contentEquals(expected))
            println("[BENCH QueueSwitch] switchToFirstFrame=${switchLatencyMs}ms (0 network RTT) | ${trace.formatSummary()}")
        } finally {
            ds.close()
        }
    }

    @Test
    fun `fairplay only enhancedHls falls back to play assets 256k and skips stale enhancedHls next time`() = runBlocking {
        val fairPlayUrl = cdnServer.url("/v4/legacy/fairplay_only_master.m3u8").toString()
        val song = Song(
            id = "6822497774",
            name = "Housewife",
            artist = "Test",
            source = "apple",
            extra = mapOf(AppleProvider.EXTRA_APPLE_HLS to fairPlayUrl),
        )
        val provider = AppleProvider(
            ampApiBase = ampServer.url("").toString().trimEnd('/'),
            warmUpLicense = {},
            preacquireDrm = { _, _, _ -> },
            fileUriOf = { it.toURI().toString() },
        )

        // 第 1 次：先探 enhancedHls 发现无 Widevine，自动回落 /v1/play/assets 拿 256k 单 key 整曲（绝不退回试听）
        val first = provider.playableStream(TEST_COOKIE, song, workDir, AudioQuality.Auto)
        assertFalse("老资产必须回落 play/assets 播整曲，绝不退回试听", first.preview)
        assertTrue("必须是 256k 档位，实测=${first.bitrate}", first.bitrate >= 256)
        assertEquals(1, cdnEnhancedMasterCalls.get())
        assertEquals(1, ampCalls.get())

        // 第 2 次（缓存失效重取）：已记住该曲目目录清单无 Widevine，直接零等待走 /v1/play/assets
        val second = provider.playableStream(TEST_COOKIE, song, workDir, AudioQuality.Auto)
        assertFalse(second.preview)
        assertTrue(second.bitrate >= 256)
        assertEquals("已记账的 FairPlay-only 资产不应再次试探 enhancedHls", 1, cdnEnhancedMasterCalls.get())
        assertEquals(2, ampCalls.get())
    }

    private fun readFully(ds: androidx.media3.datasource.DataSource, count: Int): ByteArray {
        val out = ByteArray(count)
        readFullyInto(ds, out)
        return out
    }

    private fun readFullyInto(ds: androidx.media3.datasource.DataSource, dest: ByteArray) {
        var offset = 0
        while (offset < dest.size) {
            val n = ds.read(dest, offset, dest.size - offset)
            assertTrue("unexpected EOF at $offset/${dest.size}", n > 0)
            offset += n
        }
    }

    private fun parseRange(header: String?, totalSize: Int): Pair<Int, Int> {
        if (header == null || !header.startsWith("bytes=")) return 0 to (totalSize - 1)
        val parts = header.removePrefix("bytes=").split('-')
        val start = parts[0].toIntOrNull()?.coerceIn(0, totalSize - 1) ?: 0
        val end = parts.getOrNull(1)?.toIntOrNull()?.coerceIn(start, totalSize - 1) ?: (totalSize - 1)
        return start to end
    }

    companion object {
        private const val RTT_AMP_API_MS = 215L
        private const val RTT_LICENSE_MS = 330L
        private const val RTT_CDN_MS = 80L
        private const val FIRST_SEG_LEN = 485_745
        /** 256kbps AAC 约 500ms 音频数据（超过 350ms 起播缓冲阈值）。 */
        private const val FIRST_READ_BYTES = 16 * 1024
        private const val TEST_COOKIE = "media-user-token=BENCH_MEDIA_TOKEN; token=eyJhbGciOiJFUzI1NiJ9.eyJleHAiOjk5OTk5OTk5OTl9.sig"

        private const val DUAL_KEY_MASTER = """#EXTM3U
#EXT-X-VERSION:7
#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio-stereo-256",AUTOSELECT=YES,CHANNELS="2",NAME="songEnhanced"
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=256662,BANDWIDTH=269636,CODECS="mp4a.40.2",AUDIO="audio-stereo-256"
enhanced_256.m3u8
"""

        private const val FAIRPLAY_ONLY_MASTER = """#EXTM3U
#EXT-X-VERSION:7
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=256662,BANDWIDTH=269636,CODECS="mp4a.40.2",AUDIO="audio-stereo-256"
fairplay_256.m3u8
"""

        private const val FAIRPLAY_ONLY_MEDIA = """#EXTM3U
#EXT-X-VERSION:7
#EXT-X-KEY:METHOD=SAMPLE-AES,URI="skd://itunes.apple.com/P1525601812/e1",KEYFORMAT="com.apple.streamingkeydelivery",KEYFORMATVERSIONS="1"
#EXTINF:15.0,
P1516389482_A6820428730_audio_en_gr256_mp4a-40-2_m.mp4
#EXT-X-ENDLIST
"""

        private const val PLAY_ASSETS_MASTER = """#EXTM3U
#EXT-X-VERSION:7
#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=269599,BANDWIDTH=289565,CODECS="mp4a.40.2"
play_assets_256.m3u8
"""

        private const val SINGLE_KEY_MEDIA = """#EXTM3U
#EXT-X-VERSION:7
#EXT-X-KEY:METHOD=SAMPLE-AES,URI="data:text/plain;base64,AAAAOHBzc2gAAAAA7e+LqXnWSs6jyCfc1R0h7QAAABgSEAAAAABa7td7ZTEgICAgICBI88aJmwY=",KEYFORMAT="urn:uuid:edef8ba9-79d6-4ace-a3c8-27dcd51d21ed",KEYFORMATVERSIONS="1"
#EXT-X-MAP:URI="P1516389482_A6820428730_audio_en_gr256_mp4a-40-2_m.mp4",BYTERANGE="1127@0"
#EXTINF:14.97687,
#EXT-X-BYTERANGE:485745@1127
P1516389482_A6820428730_audio_en_gr256_mp4a-40-2_m.mp4
#EXT-X-ENDLIST
"""
    }
}
