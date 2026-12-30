package com.github.mytv.music.playback

import android.net.Uri
import androidx.media3.common.util.UnstableApi
import androidx.media3.datasource.DataSource
import androidx.media3.datasource.DataSpec
import androidx.media3.datasource.TransferListener
import androidx.media3.datasource.okhttp.OkHttpDataSource
import com.github.mytv.music.data.native.NativeHttp
import okhttp3.OkHttpClient
import java.util.Locale
import java.util.concurrent.TimeUnit

/**
 * Apple Music 音频 CDN 路由：HTTPS `*.itunes.apple.com`（如 `aod.itunes.apple.com`、
 * `audio-ssl.itunes.apple.com`）交由基于 [NativeHttp.client] 派生的 OkHttp 数据源读取，
 * 其余地址原样走 [fallback]。
 *
 * 为什么要单独路由：
 * - [com.github.mytv.music.data.native.AppleProvider] 取流阶段已经通过 [NativeHttp.client]
 *   建好了到 `aod.itunes.apple.com` 的 HTTP/2 TLS 热连接；
 * - 默认的 `DefaultHttpDataSource` 走 `HttpURLConnection` 独立连接池，播放器读第一段音频
 *   分片时无法复用该连接，必须再做一次冷握手；
 * - 通过 `NativeHttp.client.newBuilder()` 派生客户端可共用同一份 `ConnectionPool`、DNS 和
 *   调度器，同时将 `callTimeout` 清零、读超时放宽到 60 秒，避免长流读取被接口超时掐断。
 */
@androidx.annotation.OptIn(UnstableApi::class)
internal class AppleCdnFactory(
    private val fallback: DataSource.Factory,
) : DataSource.Factory {
    internal val streamClient: OkHttpClient = NativeHttp.client.newBuilder()
        .callTimeout(0, TimeUnit.MILLISECONDS)
        .readTimeout(60, TimeUnit.SECONDS)
        .build()

    private val routed: DataSource.Factory = OkHttpDataSource.Factory(streamClient)
        .setUserAgent(USER_AGENT)

    override fun createDataSource(): DataSource = Source()

    private inner class Source : DataSource {
        private val listeners = mutableListOf<TransferListener>()
        private var delegate: DataSource? = null

        override fun addTransferListener(transferListener: TransferListener) {
            listeners += transferListener
        }

        override fun open(dataSpec: DataSpec): Long {
            val factory = if (covers(dataSpec.uri.scheme, dataSpec.uri.host)) routed else fallback
            val source = factory.createDataSource()
            listeners.forEach(source::addTransferListener)
            delegate = source
            return source.open(dataSpec)
        }

        override fun read(buffer: ByteArray, offset: Int, length: Int): Int =
            checkNotNull(delegate) { "open() 之前调用了 read()" }.read(buffer, offset, length)

        override fun getUri(): Uri? = delegate?.uri

        override fun getResponseHeaders(): Map<String, List<String>> =
            delegate?.responseHeaders ?: emptyMap()

        override fun close() {
            try {
                delegate?.close()
            } finally {
                delegate = null
            }
        }
    }

    companion object {
        private const val USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"

        private const val APPLE_CDN_SUFFIX = ".itunes.apple.com"

        /** 只接管 Apple 音频 CDN 的 HTTPS 请求；授权主机、明文、本机文件和其余平台均不拦截。 */
        internal fun covers(scheme: String?, host: String?): Boolean {
            if (!scheme.equals("https", ignoreCase = true)) return false
            val normalized = host?.lowercase(Locale.ROOT).orEmpty()
            return normalized.length > APPLE_CDN_SUFFIX.length &&
                normalized.endsWith(APPLE_CDN_SUFFIX) &&
                normalized != "play.itunes.apple.com"
        }
    }
}
