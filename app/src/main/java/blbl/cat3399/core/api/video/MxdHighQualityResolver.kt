package blbl.cat3399.core.api.video

import blbl.cat3399.core.api.BiliApiSource
import blbl.cat3399.core.api.video.web.WebVideoMapper
import blbl.cat3399.core.log.AppLog
import blbl.cat3399.core.net.BiliClient
import blbl.cat3399.core.prefs.AppPrefs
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
 * Dual-backend high-quality UGC (/api/bzview2) & PGC/Bangumi (/api/bzview3) resolver.
 * Supports MXD (default primary), BiliHelper (backup with HTTPS + /api/bzusta quota check),
 * and a user-defined custom server, with automatic fallback on error or preview-only streams.
 */
internal object MxdHighQualityResolver {
    private const val TAG = "MxdHQ"
    private const val DEFAULT_TARGET_QN = 120
    private const val PC_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
    private const val BILI_REFERER = "https://www.bilibili.com/"
    private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()

    private data class ServerCandidate(
        val mode: String,
        val label: String,
        val baseUrl: String,
    )

    private data class ValidationResult(
        val ok: Boolean,
        val reason: String,
        val payload: JSONObject? = null,
    )

    @Volatile
    var lastStatus: String = "尚未取流"

    var enabled: Boolean
        get() = runCatching { BiliClient.prefs.mxdHqEnabled }.getOrDefault(true)
        set(value) {
            runCatching { BiliClient.prefs.mxdHqEnabled = value }
        }

    var baseUrl: String
        get() = resolveBaseUrl(currentMode())
        set(value) {
            runCatching {
                BiliClient.prefs.hqCustomBaseUrl = value
                BiliClient.prefs.mxdHqBaseUrl = value
            }
        }

    private val mapper = WebVideoMapper(BiliApiSource.WEB)

    private val httpClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .connectTimeout(6, TimeUnit.SECONDS)
            .readTimeout(15, TimeUnit.SECONDS)
            .writeTimeout(8, TimeUnit.SECONDS)
            .build()
    }

    private val probeClient: OkHttpClient by lazy {
        OkHttpClient.Builder()
            .connectTimeout(6, TimeUnit.SECONDS)
            .readTimeout(10, TimeUnit.SECONDS)
            .build()
    }

    fun currentMode(): String =
        runCatching { BiliClient.prefs.hqServerMode }.getOrDefault(AppPrefs.HQ_MODE_MXD)

    fun modeLabel(mode: String): String =
        when (mode) {
            AppPrefs.HQ_MODE_BILIHELPER -> "BiliHelper"
            AppPrefs.HQ_MODE_CUSTOM -> "自定义"
            else -> "MXD"
        }

    fun normalizeBaseUrl(raw: String): String {
        val trimmed = raw.trim().trimEnd('/')
        if (trimmed.isBlank()) return ""
        return if (trimmed.startsWith("http://", ignoreCase = true) ||
            trimmed.startsWith("https://", ignoreCase = true)
        ) {
            trimmed
        } else {
            "https://$trimmed"
        }
    }

    fun resolveBaseUrl(mode: String): String =
        when (mode) {
            AppPrefs.HQ_MODE_BILIHELPER -> AppPrefs.DEFAULT_BILIHELPER_BASE_URL
            AppPrefs.HQ_MODE_CUSTOM -> normalizeBaseUrl(runCatching { BiliClient.prefs.hqCustomBaseUrl }.getOrDefault(""))
            else -> AppPrefs.DEFAULT_MXD_HQ_BASE_URL
        }

    private fun buildCandidateServers(): List<ServerCandidate> {
        val mode = currentMode()
        val autoFallback = runCatching { BiliClient.prefs.hqAutoFallback }.getOrDefault(true)
        val out = ArrayList<ServerCandidate>(3)
        val seen = HashSet<String>()

        fun add(m: String) {
            val url = resolveBaseUrl(m)
            if (url.isNotBlank() && seen.add(url.lowercase())) {
                out.add(ServerCandidate(mode = m, label = modeLabel(m), baseUrl = url))
            }
        }

        add(mode)
        if (autoFallback) {
            when (mode) {
                AppPrefs.HQ_MODE_MXD -> add(AppPrefs.HQ_MODE_BILIHELPER)
                AppPrefs.HQ_MODE_BILIHELPER -> add(AppPrefs.HQ_MODE_MXD)
                AppPrefs.HQ_MODE_CUSTOM -> {
                    add(AppPrefs.HQ_MODE_MXD)
                    add(AppPrefs.HQ_MODE_BILIHELPER)
                }
            }
        }
        return out
    }

    suspend fun enhanceUgcPlayStream(
        base: VideoPlayStream,
        request: VideoPlayRequest,
    ): VideoPlayStream {
        if (!enabled) return base
        val cid = request.cid?.takeIf { it > 0L } ?: return base
        val bvid = request.bvid?.trim().orEmpty()
        val aid = request.aid?.takeIf { it > 0L }
        if (bvid.isBlank() && aid == null) return base

        val candidates = buildCandidateServers()
        if (candidates.isEmpty()) {
            lastStatus = "UGC 未配置有效解析地址"
            return base
        }

        val targetQn = maxOf(request.qn, DEFAULT_TARGET_QN)
        val signedUrl = buildSignedUgcPlayUrl(bvid = bvid, aid = aid, cid = cid, qn = targetQn, fnval = request.fnval)
        val bodyJson =
            JSONObject()
                .put("ui", buildUserInfoJson())
                .put("url", signedUrl)
                .put("iic", false)

        val errors = ArrayList<String>(candidates.size)
        for ((index, candidate) in candidates.withIndex()) {
            try {
                val raw = postJson(endpoint = "${candidate.baseUrl}/api/bzview2", body = bodyJson)
                val check = validateUgcResponse(raw)
                if (!check.ok || check.payload == null) {
                    val reason = "${candidate.label}: ${check.reason}"
                    errors.add(reason)
                    AppLog.w(TAG, "UGC $reason")
                    continue
                }
                val remote = mapper.parsePlayStream(json = check.payload, request = request)
                if (!remote.hasPlayableStream()) {
                    errors.add("${candidate.label}: 解析流为空")
                    continue
                }
                val merged = mergePlayStreams(base = base, remote = remote)
                val fallbackTag = if (index > 0) " (回退)" else ""
                lastStatus = "UGC 命中 ${candidate.label}$fallbackTag qns=${merged.availableVideoQns()}"
                AppLog.i(TAG, lastStatus)
                return merged
            } catch (t: Throwable) {
                if (t is CancellationException) throw t
                val msg = singleLineMessage(t.message).ifBlank { t.javaClass.simpleName }
                errors.add("${candidate.label}: $msg")
                AppLog.w(TAG, "UGC ${candidate.label} failed: $msg")
            }
        }
        lastStatus = "UGC 失败: ${errors.joinToString(" | ")}"
        return base
    }

    suspend fun resolvePgcPlayStream(
        request: VideoPlayRequest,
        base: VideoPlayStream? = null,
    ): VideoPlayStream? {
        if (!enabled) return base
        val query =
            buildList {
                request.epId?.takeIf { it > 0L }?.let { add("ep_id=$it") }
                request.cid?.takeIf { it > 0L }?.let { add("cid=$it") }
                request.aid?.takeIf { it > 0L }?.let { add("avid=$it") }
                add("qn=${maxOf(request.qn, DEFAULT_TARGET_QN)}")
                add("fnver=0")
                add("fnval=${request.fnval}")
                add("fourk=1")
            }.joinToString("&")
        if (query.isBlank()) return base

        val candidates = buildCandidateServers()
        if (candidates.isEmpty()) {
            lastStatus = "PGC 未配置有效解析地址"
            return base
        }

        val playViewUrl = "https://api.bilibili.com/ogv/player/playview?$query"
        val bodyJson =
            JSONObject()
                .put("ui", buildUserInfoJson())
                .put("url", playViewUrl)
                .put("iic", false)

        val baseDurationMs = base?.durationMs ?: 0L
        val errors = ArrayList<String>(candidates.size)
        for ((index, candidate) in candidates.withIndex()) {
            try {
                val raw = postJson(endpoint = "${candidate.baseUrl}/api/bzview3", body = bodyJson)
                val check = validatePgcResponse(raw = raw, originalDurationMs = baseDurationMs)
                if (!check.ok || check.payload == null) {
                    val reason = "${candidate.label}: ${check.reason}"
                    errors.add(reason)
                    AppLog.w(TAG, "PGC $reason")
                    continue
                }
                val remote = mapper.parsePlayStream(json = check.payload, request = request)
                if (!remote.hasPlayableStream()) {
                    errors.add("${candidate.label}: 解析流为空")
                    continue
                }
                val result =
                    if (base != null && base.hasPlayableStream()) {
                        mergePlayStreams(base = base, remote = remote)
                    } else {
                        remote.copy(
                            dash = remote.dash?.copy(
                                videos = remote.dash.videos.map { it.copy(urls = fixUrls(it.urls)) },
                                audios = remote.dash.audios.map { it.copy(urls = fixUrls(it.urls)) },
                            ),
                            progressive = remote.progressive.map { it.copy(urls = fixUrls(it.urls)) },
                        )
                    }
                val fallbackTag = if (index > 0) " (回退)" else ""
                lastStatus = "PGC 命中 ${candidate.label}$fallbackTag qns=${result.availableVideoQns()}"
                AppLog.i(TAG, lastStatus)
                return result
            } catch (t: Throwable) {
                if (t is CancellationException) throw t
                val msg = singleLineMessage(t.message).ifBlank { t.javaClass.simpleName }
                errors.add("${candidate.label}: $msg")
                AppLog.w(TAG, "PGC ${candidate.label} failed: $msg")
            }
        }
        lastStatus = "PGC 失败: ${errors.joinToString(" | ")}"
        return base
    }

    suspend fun probeServer(mode: String = currentMode()): String =
        withContext(Dispatchers.IO) {
            val label = modeLabel(mode)
            val url = resolveBaseUrl(mode)
            if (url.isBlank()) {
                return@withContext "$label: 未填写有效地址"
            }

            val healthText =
                try {
                    val t0 = System.currentTimeMillis()
                    val req =
                        Request.Builder()
                            .url("$url/health")
                            .get()
                            .header("User-Agent", PC_UA)
                            .build()
                    probeClient.newCall(req).execute().use { resp ->
                        val cost = System.currentTimeMillis() - t0
                        val body = resp.body?.string().orEmpty()
                        if (!resp.isSuccessful) {
                            "健康探测 HTTP ${resp.code} (${cost}ms)"
                        } else {
                            val obj = runCatching { JSONObject(body) }.getOrNull()
                            val ok = obj?.optBoolean("ok", false) == true || obj?.optInt("code", -1) == 0
                            val ver = obj?.optString("version", "").orEmpty()
                            if (ok) {
                                "在线${if (ver.isNotBlank()) " v$ver" else ""} (${cost}ms)"
                            } else {
                                "响应异常 (${cost}ms)"
                            }
                        }
                    }
                } catch (t: Throwable) {
                    "连接失败: ${singleLineMessage(t.message).ifBlank { t.javaClass.simpleName }}"
                }

            val quotaText =
                try {
                    val reqBody = JSONObject().put("ui", buildUserInfoJson())
                    val req =
                        Request.Builder()
                            .url("$url/api/bzusta")
                            .post(reqBody.toString().toRequestBody(JSON_MEDIA_TYPE))
                            .header("Accept", "application/json")
                            .header("User-Agent", PC_UA)
                            .header("Referer", BILI_REFERER)
                            .build()
                    probeClient.newCall(req).execute().use { resp ->
                        val body = resp.body?.string().orEmpty()
                        if (!resp.isSuccessful) {
                            "额度接口 HTTP ${resp.code}"
                        } else {
                            val obj = runCatching { JSONObject(body) }.getOrNull()
                            if (obj == null) {
                                "额度响应非JSON"
                            } else {
                                val code = obj.optInt("code", -1)
                                if (code != 0) {
                                    val msg = singleLineMessage(obj.optString("message", obj.optString("msg", "")))
                                    "额度 code=$code${if (msg.isNotBlank()) "($msg)" else ""}"
                                } else {
                                    val data = obj.optJSONObject("data") ?: obj
                                    val unlimited = data.optBoolean("unlimited", false)
                                    val remaining = if (data.has("remainingParses")) data.optInt("remainingParses", -1) else -1
                                    when {
                                        unlimited -> "不限次"
                                        remaining >= 0 -> "剩余 $remaining 次"
                                        else -> "已连通"
                                    }
                                }
                            }
                        }
                    }
                } catch (t: Throwable) {
                    "额度查询失败"
                }

            "$label ($url)\n状态: $healthText\n额度: $quotaText"
        }

    private fun validateUgcResponse(raw: JSONObject?): ValidationResult {
        if (raw == null) return ValidationResult(false, "响应为空或非JSON")
        val code = raw.optInt("code", 0)
        if (code != 0) {
            val msg = singleLineMessage(raw.optString("message", raw.optString("msg", "")))
            return ValidationResult(false, "code=$code${if (msg.isNotBlank()) "($msg)" else ""}")
        }
        val normalized = normalizePlayPayload(raw) ?: return ValidationResult(false, "未包含有效视频流")
        return ValidationResult(true, "ok", payload = normalized)
    }

    private fun validatePgcResponse(
        raw: JSONObject?,
        originalDurationMs: Long,
    ): ValidationResult {
        if (raw == null) return ValidationResult(false, "响应为空或非JSON")
        val code = raw.optInt("code", 0)
        if (code != 0) {
            val msg = singleLineMessage(raw.optString("message", raw.optString("msg", "")))
            return ValidationResult(false, "code=$code${if (msg.isNotBlank()) "($msg)" else ""}")
        }
        val outer = raw.optJSONObject("data") ?: raw.optJSONObject("result")
            ?: return ValidationResult(false, "缺少data/result节点")
        val info = outer.optJSONObject("video_info") ?: outer

        // Filter preview-only responses (aligned with bilihelper.user.js)
        val playDetail =
            outer.optJSONObject("play_view_business_info")
                ?.optJSONObject("episode_info")
                ?.optString("play_video_type", "")
                .orEmpty()
                .ifBlank {
                    outer.optString("play_video_type", "")
                }
        val isPreview =
            outer.optInt("is_preview", 0) == 1 ||
                outer.optBoolean("is_preview", false) ||
                info.optInt("is_preview", 0) == 1 ||
                info.optBoolean("is_preview", false) ||
                playDetail.equals("preview", ignoreCase = true) ||
                outer.optString("play_check_detail", "").equals("PLAY_PREVIEW", ignoreCase = true)
        if (isPreview) {
            return ValidationResult(false, "返回试看流(preview)")
        }

        val remoteDurationMs =
            info.optLong("timelength", -1L).takeIf { it > 0L }
                ?: info.optJSONObject("dash")?.optLong("duration", -1L)?.takeIf { it > 0L }?.let { it * 1000L }
                ?: 0L
        if (originalDurationMs > 10_000L && remoteDurationMs > 0L && originalDurationMs - remoteDurationMs > 5_000L) {
            return ValidationResult(false, "时长缩短疑似试看(${remoteDurationMs / 1000}s/${originalDurationMs / 1000}s)")
        }

        val normalized = normalizePlayPayload(raw) ?: return ValidationResult(false, "未包含有效视频流")
        return ValidationResult(true, "ok", payload = normalized)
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
                    throw IllegalStateException("HTTP ${resp.code}")
                }
                val text = resp.body?.string().orEmpty()
                if (text.isBlank()) throw IllegalStateException("空响应")
                JSONObject(text)
            }
        }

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

    private fun singleLineMessage(raw: String?): String =
        raw.orEmpty().replace(Regex("\\s+"), " ").trim().take(80)
}
