package app.bbmplay.data

import app.bbmplay.audio.Stream
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody.Companion.toRequestBody
import org.schabi.newpipe.extractor.NewPipe
import org.schabi.newpipe.extractor.ServiceList
import org.schabi.newpipe.extractor.downloader.Downloader
import org.schabi.newpipe.extractor.downloader.Response
import org.schabi.newpipe.extractor.exceptions.ReCaptchaException
import org.schabi.newpipe.extractor.stream.DeliveryMethod
import org.schabi.newpipe.extractor.stream.StreamInfo
import java.io.File

/** This song will not play however often it is asked for: it is private, gone, or not for this country. Waiting for a better line is no use. */
class Unplayable(message: String) : java.io.IOException(message)

/** Finds the sound behind a song: what is on the device first, then YouTube, then the second reader. */
class Streams(private val library: Library, private val cache: SongCache, private val metered: () -> Boolean, private val second: (suspend (String) -> List<Stream>)?, private val server: () -> Server?, private val scope: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.IO), private val patience: Long = 7000L, private val reader: (suspend (String) -> List<Stream>)? = null) {
    private object Bridge : Downloader() {
        private val net by lazy { Net.client.newBuilder().callTimeout(15, java.util.concurrent.TimeUnit.SECONDS).build() }
        override fun execute(q: org.schabi.newpipe.extractor.downloader.Request): Response {
            val data = q.dataToSend(); val m = q.httpMethod()
            val b = okhttp3.Request.Builder().url(q.url()).method(m, data?.toRequestBody() ?: if (m == "POST") ByteArray(0).toRequestBody() else null).header("User-Agent", Net.BROWSER)
            for ((k, v) in q.headers()) { b.removeHeader(k); v.forEach { b.addHeader(k, it) } }
            net.newCall(b.build()).execute().use { r -> if (r.code == 429) throw ReCaptchaException("Too many requests", q.url()); return Response(r.code, r.message, r.headers.toMultimap(), r.body.string(), r.request.url.toString()) }
        }
    }
    private val found = object : LinkedHashMap<String, Pair<Long, List<Stream>>>(32, 0.75f, true) { override fun removeEldestEntry(e: MutableMap.MutableEntry<String, Pair<Long, List<Stream>>>?) = size > 60 }
    @Volatile private var ready = false

    /** Looks at the disk, so never on the screen's thread. */
    suspend fun of(t: Track, again: Boolean = false): Stream = withContext(Dispatchers.IO) { find(t, again) }
    private suspend fun find(t: Track, again: Boolean): Stream {
        // A file that would not play may have been deleted by another app: then the song comes from its source again.
        library.data.value.downloads[t.id]?.takeIf { !again || t.source == Source.File }?.let { d -> if (File(d.file).exists() || d.file.startsWith("content:")) return Stream(d.file, d.codec, d.kbps, size = d.size) }
        when (t.source) {
            Source.File -> return Stream(t.id, t.quality ?: "File")
            Source.Radio -> return Stream(t.id, t.quality ?: "Radio", hls = ".m3u8" in t.id)
            Source.Archive -> return cache.finished(t.id)?.let { Stream(it.path, t.quality.orEmpty()) } ?: Stream(t.id, t.quality.orEmpty())
            Source.Server -> return Stream((server() ?: throw Unplayable("Your music server isn't set up")).stream(t.id), t.quality.orEmpty())
            Source.YouTube -> Unit
        }
        val s = library.data.value.settings; val q = if (metered()) s.mobile else s.quality
        if (!again) Quality.entries.filter { it <= q }.forEach { k -> cache.finished("${t.id}:$k")?.let { return Stream(it.path, KEPT, size = it.length()) } }
        return choose(options(t.id, again), q)
    }

    /** Every version of the sound that YouTube has. */
    internal fun forgetOptions(id: String) { synchronized(found) { found.remove(id) } }

    /** A search under way. Whoever wants the same song waits for the same search. */
    private class Search(val fresh: Boolean) { lateinit var job: Deferred<List<Stream>>; var waiting = 0 }
    private val searches = HashMap<String, Search>()
    /** Left by everybody, but nearly there: a song that was only just skipped, or one made ready that is now tapped. */
    private var left: Search? = null

    suspend fun options(id: String, again: Boolean = false): List<Stream> {
        if (!again) synchronized(found) { found[id] }?.let { (at, l) -> if (System.currentTimeMillis() - at < 3 * 3600_000L) return l }
        val s = synchronized(searches) {
            (searches[id]?.takeIf { it.job.isActive && (it.fresh || !again) } ?: Search(again).also { n ->
                searches[id] = n
                n.job = scope.async { look(id).also { l -> synchronized(found) { found[id] = System.currentTimeMillis() to l } } }
                n.job.invokeOnCompletion { synchronized(searches) { if (searches[id] === n) searches.remove(id); if (left === n) left = null } }
            }).also { it.waiting++; if (left === it) left = null }
        }
        try { return s.job.await() } finally { synchronized(searches) {
            // Skipping through a queue must not leave a trail of searches: one may finish by itself, the one before it stops.
            if (--s.waiting == 0 && s.job.isActive) { left?.job?.cancel(); left = s }
        } }
    }
    /**
     * The direct InnerTube clients answer first: on Mozambican networks they return
     * plain stream URLs that play, while NewPipe/yt-dlp can hand back URLs YouTube
     * then refuses (bot check / missing proof token), which left the player at 0:00.
     * Every reader's answer is proved with a one-byte range request before it is
     * trusted, so a refused URL never reaches the player or a download.
     */
    private suspend fun look(id: String): List<Stream> {
        var dead: Exception? = null
        val direct = try { proved(innertube(id)) } catch (e: CancellationException) { throw e } catch (e: Exception) { if (offline(e)) dead = e; emptyList() }
        if (direct.isNotEmpty()) return direct
        if (dead != null) throw java.io.IOException(plain(dead))
        val first = scope.async { reader?.invoke(id) ?: newPipe(id) }
        val l = try { race(patience, listOf(
            suspend { try { proved(first.await()).ifEmpty { null } } catch (e: CancellationException) { throw e } catch (e: Exception) { if (offline(e)) dead = e; throw e } },
            suspend { if (dead != null) null else second?.invoke(id)?.let { proved(it) }?.ifEmpty { null } })) }
        catch (e: CancellationException) { throw e } catch (e: Exception) { throw if (offline(e)) java.io.IOException(plain(e)) else Unplayable(plain(e)) }
        finally { first.cancel() }
        return l ?: throw Unplayable(plain(null))
    }
    /** Keeps a reader's streams only if the best of them actually answers a range request. */
    private suspend fun proved(l: List<Stream>): List<Stream> {
        val best = l.filterNot { it.hls }.maxByOrNull { it.kbps } ?: return l
        val ok = withContext(Dispatchers.IO) { runCatching {
            val b = okhttp3.Request.Builder().url(best.url).header("User-Agent", Net.BROWSER).header("Range", "bytes=0-0")
            best.headers.forEach { (k, v) -> b.header(k, v) }
            Net.client.newBuilder().callTimeout(10, java.util.concurrent.TimeUnit.SECONDS).build()
                .newCall(b.build()).execute().use { it.code in listOf(200, 206) }
        }.getOrDefault(false) }
        return if (ok) l else emptyList()
    }
    /** A link for a song that is being fetched, when its old one has run out half way. It has to lead to the very same file. */
    suspend fun renewed(key: String): Stream? {
        val p = key.split(':'); val own = p[0] == "dl"; if (p.size != (if (own) 4 else 2) || p.any { it.isEmpty() }) return null
        val q = if (own) null else Quality.entries.firstOrNull { it.name == p[1] } ?: return null
        val l = options(if (own) p[1] else p[0], again = true)
        return if (q != null) choose(l, q) else l.firstOrNull { it.codec == p[2] && "${it.kbps}" == p[3] }
    }
    private suspend fun newPipe(id: String): List<Stream> = withContext(Dispatchers.IO) {
        if (!ready) { NewPipe.init(Bridge, org.schabi.newpipe.extractor.localization.Localization(YtMusic.language), org.schabi.newpipe.extractor.localization.ContentCountry(YtMusic.region)); ready = true }
        val info = runInterruptible { StreamInfo.getInfo(ServiceList.YouTube, "https://www.youtube.com/watch?v=$id") }
        val best = info.audioStreams.filter { it.isUrl && it.deliveryMethod == DeliveryMethod.PROGRESSIVE_HTTP && it.audioTrackType != org.schabi.newpipe.extractor.stream.AudioTrackType.DUBBED }
        best.map { a -> Stream(a.content, if (a.codec.orEmpty().contains("opus")) "Opus" else "AAC", (a.bitrate.takeIf { it > 0 }?.div(1000)) ?: a.averageBitrate.coerceAtLeast(0)) }
            .ifEmpty { info.hlsUrl?.takeIf { it.isNotEmpty() }?.let { listOf(Stream(it, "AAC", hls = true)) }.orEmpty() }
    }

    /** Player clients that answer without a bot check on networks YouTube flags. */
    private suspend fun innertube(id: String): List<Stream> = withContext(Dispatchers.IO) {
        val clients = listOf(
            Triple("ANDROID_VR", "1.65.10", """"deviceMake":"Oculus","deviceModel":"Quest 3","androidSdkVersion":32,"osName":"Android","osVersion":"12L","""),
            Triple("IOS", "20.10.4", """"deviceMake":"Apple","deviceModel":"iPhone16,2","osName":"iOS","osVersion":"18.3.2.22D82","""),
            Triple("ANDROID", "20.10.38", """"androidSdkVersion":35,"osName":"Android","osVersion":"15","""),
        )
        for ((name, version, extra) in clients) {
            val body = """{"context":{"client":{"clientName":"$name","clientVersion":"$version","hl":"en","gl":"${YtMusic.region}",$extra"userAgent":"Mozilla/5.0"}},"videoId":"$id","playbackContext":{"contentPlaybackContext":{"html5Preference":"HTML5_PREF_WANTS"}}}"""
            val req = okhttp3.Request.Builder().url("https://www.youtube.com/youtubei/v1/player?prettyPrint=false")
                .post(body.toRequestBody("application/json".toMediaType()))
                .header("User-Agent", "Mozilla/5.0").build()
            val out = runCatching {
                Net.client.newBuilder().callTimeout(12, java.util.concurrent.TimeUnit.SECONDS).build().newCall(req).execute().use { r ->
                    if (!r.isSuccessful) return@use emptyList()
                    val d = json.parseToJsonElement(r.body.string())
                    if (d.at("playabilityStatus", "status").str != "OK") return@use emptyList()
                    d.at("streamingData", "adaptiveFormats").list.mapNotNull { f ->
                        val mime = f["mimeType"].str.orEmpty(); val url = f["url"].str
                        if (!mime.startsWith("audio") || url.isNullOrEmpty()) null
                        else Stream(url, if ("opus" in mime) "Opus" else "AAC", ((f["bitrate"].long ?: f["averageBitrate"].long ?: 0) / 1000).toInt())
                    }
                }
            }.getOrDefault(emptyList())
            if (out.isNotEmpty()) return@withContext out
        }
        emptyList()
    }
    companion object {
        /** Nothing is wrong with the song: the line is. */
        fun offline(e: Throwable?) = generateSequence(e) { it.cause }.take(8).any { it is java.net.UnknownHostException || it is java.net.SocketException || it is java.io.InterruptedIOException || it is javax.net.ssl.SSLException }
        const val KEPT = "Kept on this device"
        fun choose(l: List<Stream>, q: Quality): Stream = when (q) {
            // Opus holds more of the music than AAC at the same rate.
            Quality.Best -> l.maxWith(compareBy<Stream> {
                it.codec.substringBefore(' ').lowercase() in setOf("flac", "alac", "pcm", "aiff")
            }.thenBy { it.kbps * if (it.codec == "Opus") 1.25 else 1.0 })
            Quality.Balanced -> l.filter { it.kbps in 90..140 }.maxByOrNull { it.kbps } ?: l.minBy { kotlin.math.abs(it.kbps - 128) }
            Quality.Saver -> l.minBy { it.kbps.takeIf { k -> k > 0 } ?: 999 }
        }
        fun plain(e: Throwable?): String { val m = generateSequence(e) { it.cause }.mapNotNull { it.message }.joinToString(" ")
            return when {
                "not a bot" in m || "LOGIN_REQUIRED" in m -> "YouTube wants to check this network for robots. Wait a little, or switch between Wi-Fi and mobile data"
                "country" in m || "region" in m -> "This song isn't released in your country"
                "age" in m.lowercase() && "restrict" in m.lowercase() -> "YouTube asks for an account for this one"
                "private" in m.lowercase() -> "This song is private"
                offline(e) || "Unable to resolve" in m || "timeout" in m.lowercase() -> "No connection. Downloads still play"
                "unavailable" in m.lowercase() -> "This song is no longer on YouTube"
                else -> "This song can't be played right now"
            } }
    }
    fun key(t: Track): String = when (t.source) { Source.YouTube -> "${t.id}:${library.data.value.settings.let { if (metered()) it.mobile else it.quality }}"; Source.Server -> "server:${t.id}"; else -> t.id }
}

/** What yt-dlp says about a song's sound. */
fun parseReader(out: String): List<Stream> { val d = runCatching { json.parseToJsonElement(out.lineSequence().last { it.startsWith("{") }) }.getOrNull() ?: return emptyList()
    return d["formats"].list.filter { it["vcodec"].str == "none" && it["acodec"].str !in listOf(null, "none") && it["protocol"].str in listOf("https", "http") }.mapNotNull { f -> Stream(f["url"].str ?: return@mapNotNull null, if (f["acodec"].str!!.contains("opus")) "Opus" else "AAC", f["abr"].str?.toDoubleOrNull()?.toInt() ?: 0, headers = (f["http_headers"] as? kotlinx.serialization.json.JsonObject)?.mapNotNull { (k, v) -> v.str?.let { k to it } }?.toMap().orEmpty()) } }

