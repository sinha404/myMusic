package com.github.mytv.music.playback

import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.DataSource
import com.github.mytv.music.data.native.NativeHttp
import mockwebserver3.MockResponse
import mockwebserver3.MockWebServer
import okhttp3.Call
import okhttp3.EventListener
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Proxy
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Apple Music 起播连接复用与预热：
 * - 授权回调复用 [NativeHttp.client]，不按曲目新建连接池；
 * - 预热发轻量 HEAD 请求并真正复用底层连接，45 秒冷却内不重复发；
 * - 音频 CDN 数据源与 [NativeHttp.client] 共享连接池，同时取消 callTimeout 防长流被掐断。
 */
@androidx.annotation.OptIn(UnstableApi::class)
class ApplePlaybackConnectionTest {

    @Before
    fun setUp() {
        AppleWidevineDrmCallback.resetWarmUpForTest()
    }

    @After
    fun tearDown() {
        AppleWidevineDrmCallback.resetWarmUpForTest()
    }

    @Test
    fun `widevine callback reuses shared NativeHttp client by default`() {
        val first = AppleWidevineDrmCallback(cookieProvider = { "" }, adamId = "1", pssh = "p1")
        val second = AppleWidevineDrmCallback(cookieProvider = { "" }, adamId = "2", pssh = "p2")
        assertSame(NativeHttp.client, first.client)
        assertSame(first.client.connectionPool, second.client.connectionPool)
    }

    @Test
    fun `warmup sends HEAD and lets subsequent request reuse the same socket`() {
        val server = MockWebServer()
        server.enqueue(MockResponse(code = 405))
        server.enqueue(MockResponse(code = 200, body = """{"license":"ok"}"""))
        server.start()
        val connectStartCount = AtomicInteger(0)
        val connectEndCount = AtomicInteger(0)
        val firstDone = CountDownLatch(1)
        val client = OkHttpClient.Builder()
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(5, TimeUnit.SECONDS)
            .eventListener(object : EventListener() {
                override fun connectStart(call: Call, inetSocketAddress: InetSocketAddress, proxy: Proxy) {
                    connectStartCount.incrementAndGet()
                }

                override fun connectEnd(
                    call: Call,
                    inetSocketAddress: InetSocketAddress,
                    proxy: Proxy,
                    protocol: Protocol?,
                ) {
                    connectEndCount.incrementAndGet()
                }

                override fun callEnd(call: Call) {
                    firstDone.countDown()
                }

                override fun callFailed(call: Call, ioe: IOException) {
                    firstDone.countDown()
                }
            })
            .build()
        try {
            val url = server.url("/WebObjects/MZPlay.woa/wa/acquireWebPlaybackLicense").toString()
            assertTrue(AppleWidevineDrmCallback.warmUpConnection(client = client, url = url, nowMs = 10_000L))
            val warmReq = server.takeRequest(5, TimeUnit.SECONDS)
            assertEquals("HEAD", warmReq?.method)
            // OkHttp 在释放连接回连接池之后才回调 callEnd，用 latch 等它比 sleep 确定得多
            assertTrue("warmup call did not complete in time", firstDone.await(5, TimeUnit.SECONDS))
            assertEquals(1, client.connectionPool.idleConnectionCount())
            val startsAfterWarmup = connectStartCount.get()

            client.newCall(Request.Builder().url(url).build()).execute().use { resp ->
                assertEquals(200, resp.code)
            }
            val secondReq = server.takeRequest(5, TimeUnit.SECONDS)
            assertEquals("GET", secondReq?.method)
            assertEquals(2, server.requestCount)
            // 第二次请求必须直接复用预热连接：不再发起任何新的建连尝试，全过程只成功建连一次
            assertEquals(
                "second request should reuse warmed socket (startsBefore=$startsAfterWarmup, startsAfter=${connectStartCount.get()}, connectEnds=${connectEndCount.get()})",
                startsAfterWarmup,
                connectStartCount.get(),
            )
            assertEquals(1, connectEndCount.get())
        } finally {
            server.close()
            client.dispatcher.executorService.shutdown()
            client.connectionPool.evictAll()
        }
    }

    @Test
    fun `warmup throttles within cooldown and resets after license activity`() {
        val server = MockWebServer()
        server.enqueue(MockResponse(code = 405))
        server.enqueue(MockResponse(code = 405))
        server.start()
        val twoDone = CountDownLatch(2)
        val client = OkHttpClient.Builder()
            .eventListener(object : EventListener() {
                override fun callEnd(call: Call) = twoDone.countDown()
                override fun callFailed(call: Call, ioe: IOException) = twoDone.countDown()
            })
            .build()
        try {
            val url = server.url("/").toString()
            assertTrue(AppleWidevineDrmCallback.warmUpConnection(client = client, url = url, nowMs = 1_000L))
            assertEquals("HEAD", server.takeRequest(5, TimeUnit.SECONDS)?.method)
            // 冷却期内不再重复预热
            assertFalse(AppleWidevineDrmCallback.warmUpConnection(client = client, url = url, nowMs = 45_999L))
            // 时钟回拨不应卡死预热
            assertTrue(AppleWidevineDrmCallback.warmUpConnection(client = client, url = url, nowMs = 500L))
            assertEquals("HEAD", server.takeRequest(5, TimeUnit.SECONDS)?.method)
            assertTrue("warmup calls did not finish", twoDone.await(5, TimeUnit.SECONDS))
            assertEquals(2, server.requestCount)

            // 真实授权刚活跃过也会刷新冷却，避免下一首切歌又发多余 HEAD
            AppleWidevineDrmCallback.markLicenseConnectionWarm(nowMs = 100_000L)
            assertFalse(AppleWidevineDrmCallback.warmUpConnection(client = client, url = url, nowMs = 120_000L))
            assertTrue(AppleWidevineDrmCallback.shouldWarmUp(nowMs = 145_000L))
        } finally {
            server.close()
            client.dispatcher.executorService.shutdown()
            client.connectionPool.evictAll()
        }
    }

    @Test
    fun `apple cdn factory routes only https apple audio hosts`() {
        assertTrue(AppleCdnFactory.covers("https", "aod.itunes.apple.com"))
        assertTrue(AppleCdnFactory.covers("HTTPS", "AOD.ITUNES.APPLE.COM"))
        assertTrue(AppleCdnFactory.covers("https", "audio-ssl.itunes.apple.com"))
        assertTrue(AppleCdnFactory.covers("https", "streamingaudio.itunes.apple.com"))

        // 授权主机、明文、本机文件与其他域名一律不拦截
        assertFalse(AppleCdnFactory.covers("https", "play.itunes.apple.com"))
        assertFalse(AppleCdnFactory.covers("https", ".itunes.apple.com"))
        assertFalse(AppleCdnFactory.covers("http", "aod.itunes.apple.com"))
        assertFalse(AppleCdnFactory.covers("file", ""))
        assertFalse(AppleCdnFactory.covers("content", "media"))
        assertFalse(AppleCdnFactory.covers("https", "music.apple.com"))
        assertFalse(AppleCdnFactory.covers("https", "aod.itunes.apple.com.evil.com"))
        assertFalse(AppleCdnFactory.covers("https", null))
        assertFalse(AppleCdnFactory.covers(null, "aod.itunes.apple.com"))
    }

    @Test
    fun `apple cdn factory shares NativeHttp connection pool with streaming timeouts`() {
        val dummyFallback = DataSource.Factory { throw UnsupportedOperationException() }
        val factory = AppleCdnFactory(dummyFallback)
        assertSame(NativeHttp.client.connectionPool, factory.streamClient.connectionPool)
        assertSame(NativeHttp.client.dispatcher, factory.streamClient.dispatcher)
        assertEquals(0, factory.streamClient.callTimeoutMillis)
        assertEquals(60_000, factory.streamClient.readTimeoutMillis)
        assertTrue(factory.streamClient.followRedirects)
        assertTrue(factory.streamClient.followSslRedirects)
    }
}
