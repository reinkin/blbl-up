package blbl.cat3399.core.api.video

import blbl.cat3399.core.api.BiliApiSource
import blbl.cat3399.core.api.video.web.WebVideoMapper
import blbl.cat3399.core.log.AppLog
import blbl.cat3399.core.net.BiliClient
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.json.JSONObject
import java.net.URLEncoder
import java.util.concurrent.TimeUnit

/**
 * MXD high-quality UGC (/api/bzview2) & PGC/Bangumi (/api/bzview3) resolver.
 * Strictly additive: failures gracefully fall back to official streams.
 */
internal object MxdHighQualityResolver {
    private const val TAG = "MxdHQ"
    private const val DEFAULT_BASE_URL = "http://mxd.indevs.in"
    private const val DEFAULT_TARGET_QN = 120
    private const val PC_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
    private const val BILI_REFERER = "https://www.bilibili.com/"
    private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()

    var enabled: Boolean
        get() = runCatching { BiliClient.prefs.mxdHqEnabled }.getOrDefault(true)
        set(value) {
            runCatching { BiliClient.prefs.mxdHqEnabled = value }
        }

    var baseUrl: String
        get() = runCatching { BiliClient.prefs.mxdHqBaseUrl }.getOrDefault(DEFAULT_BASE_URL)
        set(value) {
            runCatching { BiliClient.prefs.mxdHqBaseUrl = value }
        }

    private val mapper = WebVideoMapper(BiliApiSource.WEB)

    private val httpClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .connectTimeout(6, TimeUnit.SECONDS)
            .readTimeout(12, TimeUnit.SECONDS)
            .writeTimeout(8, TimeUnit.SECONDS)
            .build()
    }

    suspend fun enhanceUgcPlayStream(
        base: VideoPlayStream,
        request: VideoPlayRequest,
    ): VideoPlayStream {
        if (!enabled) return base
        return try {
            val cid = request.cid?.takeIf { it > 0L } ?: return base
            val bvid = request.bvid?.trim().orEmpty()
            val aid = request.aid?.takeIf { it > 0L }
            if (bvid.isBlank() && aid == null) return base

            val targetQn = maxOf(request.qn, DEFAULT_TARGET_QN)
            val signedUrl = buildSignedUgcPlayUrl(bvid = bvid, aid = aid, cid = cid, qn = targetQn, fnval = request.fnval)
            val bodyJson =
                JSONObject()
                    .put("ui", buildUserInfoJson())
                    .put("url", signedUrl)
            val raw = postJson(endpoint = "${baseUrl.trimEnd('/')}/api/bzview2", body = bodyJson) ?: return base
            val normalized = normalizePlayPayload(raw) ?: return base
            val remote = mapper.parsePlayStream(json = normalized, request = request)
            if (!remote.hasPlayableStream()) return base
            val merged = mergePlayStreams(base = base, remote = remote)
            AppLog.i(TAG, "UGC enhanced qns=${merged.availableVideoQns()} baseQns=${base.availableVideoQns()}")
            merged
        } catch (t: Throwable) {
            if (t is CancellationException) throw t
            AppLog.w(TAG, "UGC enhance failed: ${t.message}")
            base
        }
    }

    suspend fun resolvePgcPlayStream(
        request: VideoPlayRequest,
        base: VideoPlayStream? = null,
    ): VideoPlayStream? {
        if (!enabled) return base
        return try {
            val targetQn = maxOf(request.qn, DEFAULT_TARGET_QN)
            val query =
                buildList {
                    request.epId?.takeIf { it > 0L }?.let { add("ep_id=$it") }
                    request.cid?.takeIf { it > 0L }?.let { add("cid=$it") }
                    request.aid?.takeIf { it > 0L }?.let { add("avid=$it") }
                    add("qn=$targetQn")
                    add("fnver=0")
                    add("fnval=${request.fnval}")
                    add("fourk=1")
                }.joinToString("&")
            if (query.isBlank()) return base

            val playViewUrl = "https://api.bilibili.com/ogv/player/playview?$query"
            val bodyJson =
                JSONObject()
                    .put("ui", buildUserInfoJson())
                    .put("url", playViewUrl)
            val raw = postJson(endpoint = "${baseUrl.trimEnd('/')}/api/bzview3", body = bodyJson) ?: return base
            val normalized = normalizePlayPayload(raw) ?: return base
            val remote = mapper.parsePlayStream(json = normalized, request = request)
            if (!remote.hasPlayableStream()) return base
            val result = if (base != null && base.hasPlayableStream()) mergePlayStreams(base = base, remote = remote) else remote
            AppLog.i(TAG, "PGC resolved qns=${result.availableVideoQns()} baseQns=${base?.availableVideoQns()}")
            result
        } catch (t: Throwable) {
            if (t is CancellationException) throw t
            AppLog.w(TAG, "PGC resolve failed: ${t.message}")
            base
        }
    }

    private suspend fun buildSignedUgcPlayUrl(
        bvid: String,
        aid: Long?,
        cid: Long,
        qn: Int,
        fnval: Int,
    ): String {
        val params =
            buildMap {
                if (bvid.isNotBlank()) put("bvid", bvid)
                if (aid != null) put("avid", aid.toString())
                put("cid", cid.toString())
                put("qn", qn.toString())
                put("fn", qn.toString())
                put("fnver", "0")
                put("fnval", fnval.toString())
                put("fourk", "1")
            }
        return runCatching {
            val keys = BiliClient.ensureWbiKeys()
            BiliClient.signedWbiUrl(path = "/x/player/wbi/playurl", params = params, keys = keys)
        }.getOrElse {
            val qs =
                params.entries.joinToString("&") { (k, v) ->
                    "${URLEncoder.encode(k, "UTF-8")}=${URLEncoder.encode(v, "UTF-8")}"
                }
            "https://api.bilibili.com/x/player/wbi/playurl?$qs"
        }
    }

    private fun buildUserInfoJson(): JSONObject {
        val mid = BiliClient.cookies.getCookieValue("DedeUserID")?.trim().orEmpty().ifBlank { "0" }
        val csrf = BiliClient.cookies.getCookieValue("bili_jct")?.trim().orEmpty()
        val cookie = BiliClient.cookies.cookieHeaderFor("https://api.bilibili.com").orEmpty()
        return JSONObject()
            .put("ua", PC_UA)
            .put("mid", mid)
            .put("vip", 0)
            .put("level", 6)
            .put("money", 0)
            .put("cookie", cookie)
            .put("csrf", csrf)
            .put("face", "")
            .put("name", "blbl")
    }

    private suspend fun postJson(
        endpoint: String,
        body: JSONObject,
    ): JSONObject? =
        withContext(Dispatchers.IO) {
            val req =
                Request.Builder()
                    .url(endpoint)
                    .post(body.toString().toRequestBody(JSON_MEDIA_TYPE))
                    .header("Accept", "application/json")
                    .header("User-Agent", PC_UA)
                    .header("Referer", BILI_REFERER)
                    .build()
            httpClient.newCall(req).execute().use { resp ->
                if (!resp.isSuccessful) {
                    AppLog.w(TAG, "HTTP ${resp.code} from $endpoint")
                    return@withContext null
                }
                val text = resp.body?.string().orEmpty()
                if (text.isBlank()) return@withContext null
                val json = JSONObject(text)
                val code = json.optInt("code", 0)
                if (code != 0) {
                    AppLog.w(TAG, "API code=$code msg=${json.optString("message", json.optString("msg", ""))}")
                }
                json
            }
        }

    /**
     * Normalize varied response shapes from bzview2 / bzview3 into `{ "data": { dash/durl/support_formats... } }`
     * so `WebVideoMapper.parsePlayStream` can parse it uniformly.
     */
    private fun normalizePlayPayload(raw: JSONObject): JSONObject? {
        val candidates =
            listOfNotNull(
                raw.optJSONObject("result")?.optJSONObject("video_info"),
                raw.optJSONObject("data")?.optJSONObject("video_info"),
                raw.optJSONObject("video_info"),
                raw.optJSONObject("result"),
                raw.optJSONObject("data"),
                raw,
            )
        val payload =
            candidates.firstOrNull { obj ->
                obj.optJSONObject("dash") != null || obj.optJSONArray("durl") != null
            } ?: return null
        return JSONObject().put("code", 0).put("data", payload)
    }

    private fun mergePlayStreams(
        base: VideoPlayStream,
        remote: VideoPlayStream,
    ): VideoPlayStream {
        val baseVideos = base.dash?.videos.orEmpty()
        val remoteVideos = remote.dash?.videos.orEmpty()
        val videoMap = LinkedHashMap<Pair<Int, Int>, VideoTrack>()
        // Put remote first so higher-quality or unlocked tracks take priority, then keep base tracks for missing entries.
        for (t in remoteVideos) {
            if (t.urls.isNotEmpty()) videoMap[t.qn to t.codecid] = t
        }
        for (t in baseVideos) {
            if (t.urls.isNotEmpty()) videoMap.putIfAbsent(t.qn to t.codecid, t)
        }

        val baseAudios = base.dash?.audios.orEmpty()
        val remoteAudios = remote.dash?.audios.orEmpty()
        val audioMap = LinkedHashMap<Pair<Int, VideoAudioKind>, AudioTrack>()
        for (a in remoteAudios) {
            if (a.urls.isNotEmpty()) audioMap[a.id to a.kind] = a
        }
        for (a in baseAudios) {
            if (a.urls.isNotEmpty()) audioMap.putIfAbsent(a.id to a.kind, a)
        }

        val formatMap = LinkedHashMap<Int, VideoSupportFormat>()
        for (f in remote.supportFormats) {
            if (f.quality > 0) formatMap[f.quality] = f
        }
        for (f in base.supportFormats) {
            if (f.quality > 0) formatMap.putIfAbsent(f.quality, f)
        }

        val mergedDash =
            if (videoMap.isNotEmpty() || audioMap.isNotEmpty()) {
                VideoDashStream(
                    durationMs = base.dash?.durationMs ?: remote.dash?.durationMs,
                    videos = videoMap.values.sortedByDescending { it.qn }.map { it.copy(urls = fixUrls(it.urls)) },
                    audios = audioMap.values.map { it.copy(urls = fixUrls(it.urls)) },
                )
            } else {
                base.dash ?: remote.dash
            }

        val mergedProgressive =
            (if (base.progressive.isNotEmpty()) base.progressive else remote.progressive)
                .map { it.copy(urls = fixUrls(it.urls)) }

        return base.copy(
            durationMs = base.durationMs ?: remote.durationMs,
            dash = mergedDash,
            progressive = mergedProgressive,
            supportFormats = formatMap.values.sortedByDescending { it.quality },
            clipSegments = if (base.clipSegments.isNotEmpty()) base.clipSegments else remote.clipSegments,
            resume = base.resume ?: remote.resume,
        )
    }

    private fun fixUrls(urls: List<String>): List<String> =
        urls.map { it.replace("-mirrorcosov.", "-mirrorcos.") }
}
