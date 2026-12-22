import os
import time
import json
import asyncio
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.concurrency import run_in_threadpool
from yandex_music import Client

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Telegram bot token from BotFather
BOT_TOKEN = os.getenv("BOT_TOKEN", "9115670177:AAGHG9IrgvtXWWtT9p1tIhvqeK88SBypmQQ")

# URL of your GitHub Pages frontend (must be HTTPS and public)
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://nws4314-spec.github.io/MusicGram/")

YANDEX_TOKEN = os.getenv("YANDEX_TOKEN", "")

token_file = "yandex_token.txt"
if not YANDEX_TOKEN and os.path.exists(token_file):
    try:
        with open(token_file, "r", encoding="utf-8") as f:
            YANDEX_TOKEN = f.read().strip()
    except Exception as e:
        print("Error reading yandex_token.txt:", e)

client = None
if YANDEX_TOKEN:
    try:
        client = Client(YANDEX_TOKEN).init()
        print("Yandex Music client initialized")
    except Exception as e:
        print("Yandex init error:", e)
        client = None
else:
    print("WARNING: YANDEX_TOKEN not found. Run yandex_login.py first.")

# direct link cache: { track_id: (url, expires_ts) }
stream_cache = {}


def cover_url(uri):
    if not uri:
        return ""
    if "%%" in uri:
        uri = uri.replace("%%", "600x600")
    if uri.startswith("//"):
        uri = "https:" + uri
    elif not uri.startswith("http"):
        uri = "https://" + uri
    return uri


def track_to_dict(track):
    artists = getattr(track, "artists", []) or []
    artist_names = ", ".join([a.name for a in artists if getattr(a, "name", None)]) or "Unknown Artist"

    main_artist_id = None
    if artists and getattr(artists[0], "id", None):
        main_artist_id = artists[0].id
    else:
        albums_tmp = getattr(track, "albums", []) or []
        if albums_tmp and getattr(albums_tmp[0], "artists", None):
            album_artists = albums_tmp[0].artists
            if album_artists and getattr(album_artists[0], "id", None):
                main_artist_id = album_artists[0].id

    albums = getattr(track, "albums", []) or []
    album_title = albums[0].title if albums and getattr(albums[0], "title", None) else "Yandex Music"
    album_id = albums[0].id if albums and getattr(albums[0], "id", None) else None

    cover = getattr(track, "cover_uri", None)
    if not cover and albums:
        cover = getattr(albums[0], "cover_uri", None)

    return {
        "id": getattr(track, "id", None),
        "title": getattr(track, "title", "Unknown") or "Unknown",
        "artist": artist_names,
        "artist_id": main_artist_id,
        "album": album_title,
        "album_id": album_id,
        "cover": cover_url(cover),
        "duration_ms": getattr(track, "duration_ms", 0) or 0,
        "lyrics_available": bool(getattr(track, "lyrics_available", False)),
    }


def album_to_dict(album):
    return {
        "id": getattr(album, "id", None),
        "title": getattr(album, "title", "Unknown") or "Unknown",
        "year": getattr(album, "year", None),
        "cover": cover_url(getattr(album, "cover_uri", None)),
        "track_count": getattr(album, "track_count", 0) or 0,
    }


def do_search(query, limit=50):
    if not client:
        return []

    queries = [query.strip()]
    if " - " in query:
        parts = query.split(" - ", 1)
        queries.append(parts[1].strip())
        queries.append(f"{parts[0].strip()} {parts[1].strip()}")

    out = []
    seen = set()

    for q in queries:
        if not q:
            continue
        for page in (0, 1, 2):
            if len(out) >= limit:
                break
            try:
                res = client.search(q, type_="track", nocorrect=True, page=page)
                tracks_obj = getattr(res, "tracks", None)
                tracks = getattr(tracks_obj, "results", None) or []
                if not tracks:
                    break
                for t in tracks:
                    d = track_to_dict(t)
                    key = d.get("id")
                    if key and key not in seen:
                        seen.add(key)
                        out.append(d)
            except Exception as e:
                print("Yandex search error:", e)
                break
        if len(out) >= limit:
            break

    return out[:limit]


def do_get_direct_url(track_id):
    now = time.time()
    cached = stream_cache.get(track_id)
    if cached and cached[1] > now:
        return cached[0]

    if not client:
        raise Exception("Yandex client not initialized")

    best = None
    try:
        infos = client.tracks_download_info(track_id, get_direct_links=True)
        for info in infos or []:
            link = getattr(info, "direct_link", None)
            if not link and hasattr(info, "get_direct_link"):
                try:
                    link = info.get_direct_link()
                except Exception:
                    link = None
            if not link:
                continue
            codec = (getattr(info, "codec", "") or "").lower()
            bitrate = getattr(info, "bitrate_in_kbps", 0) or 0
            score = bitrate + (100 if codec == "mp3" else 0)
            if best is None or score > best[0]:
                best = (score, link)
    except Exception as e:
        print("tracks_download_info error:", e)

    if best is None:
        try:
            file_info = client.tracks_file_info(track_id)
            items = file_info if isinstance(file_info, (list, tuple)) else [file_info]
            for it in items:
                url = getattr(it, "url", None)
                if url:
                    best = (0, url)
                    break
        except Exception as e:
            print("tracks_file_info fallback error:", e)

    if best is None:
        try:
            tracks = client.tracks([track_id])
            if tracks:
                t = tracks[0]
                infos = t.get_download_info() or []
                for info in infos:
                    url = info.get_direct_link()
                    if url:
                        best = (0, url)
                        break
        except Exception as e:
            print("track get_download_info fallback error:", e)

    if best is None:
        raise Exception("No direct download link found")

    url = best[1]
    stream_cache[track_id] = (url, now + 3600)
    return url


def do_get_lyrics(track_id):
    if not client:
        return ""
    try:
        lyrics = client.tracks_lyrics(track_id)
        if not lyrics:
            return ""
        if hasattr(lyrics, "fetch_text"):
            return lyrics.fetch_text() or ""
        return getattr(lyrics, "text", "") or ""
    except Exception as e:
        print("Lyrics error:", e)
        return ""


def do_artist(artist_id):
    if not client:
        return None
    try:
        name = "Artist"
        cover = ""
        try:
            artists = client.artists([artist_id])
            if artists:
                a = artists[0]
                name = getattr(a, "name", name)
                cover = cover_url(getattr(a, "cover", None) or getattr(a, "og_image", None))
        except Exception:
            pass

        popular_tracks = []
        albums = []
        try:
            at = client.artists_tracks(artist_id)
            tracks = getattr(at, "tracks", []) or []
            albums_raw = getattr(at, "albums", []) or []
            for t in tracks[:40]:
                popular_tracks.append(track_to_dict(t))
            for al in albums_raw[:20]:
                albums.append(album_to_dict(al))
        except Exception as e:
            print("artists_tracks error:", e)

        return {
            "id": artist_id,
            "name": name,
            "cover": cover,
            "tracks": popular_tracks,
            "albums": albums,
        }
    except Exception as e:
        print("Artist error:", e)
        return None


def do_album(album_id):
    if not client:
        return None
    try:
        album = client.albums_with_tracks(album_id)
        if not album:
            return None
        tracks = []
        volumes = getattr(album, "volumes", []) or []
        for vol in volumes:
            for t in vol:
                tracks.append(track_to_dict(t))
        return {
            "id": getattr(album, "id", None),
            "title": getattr(album, "title", "Album") or "Album",
            "cover": cover_url(getattr(album, "cover_uri", None)),
            "tracks": tracks,
        }
    except Exception as e:
        print("Album error:", e)
        return None


def do_mix(artists_csv):
    if not client:
        return []

    try:
        res = client.rotor_station_tracks("user:onyourwave")
        items = getattr(res, "sequence", res) or []
        wave_tracks = []
        seen = set()
        for it in items:
            t = getattr(it, "track", it)
            if t and getattr(t, "id", None):
                d = track_to_dict(t)
                if d["id"] not in seen:
                    seen.add(d["id"])
                    wave_tracks.append(d)
        if wave_tracks:
            return wave_tracks[:30]
    except Exception as e:
        print("Rotor wave unavailable, fallback:", e)

    artist_list = [a.strip() for a in (artists_csv or "").split(",") if a.strip()]
    out = []
    seen = set()
    for artist in artist_list[:6]:
        tracks = do_search(artist, 10)
        for t in tracks:
            key = t.get("id")
            if key and key not in seen:
                seen.add(key)
                out.append(t)
    return out[:30]


# --- TELEGRAM BOT HELPERS ---
async def tg_set_menu_button():
    if not BOT_TOKEN:
        return
    try:
        async with httpx.AsyncClient(timeout=15.0) as hc:
            r = await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/setChatMenuButton",
                json={
                    "menu_button": {
                        "type": "web_app",
                        "text": "Открыть MusicGram",
                        "web_app": {"url": WEBAPP_URL},
                    }
                },
            )
            print("setChatMenuButton:", r.status_code, r.text[:200])
    except Exception as e:
        print("setChatMenuButton error:", e)


async def tg_send_start(chat_id):
    try:
        async with httpx.AsyncClient(timeout=15.0) as hc:
            await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": "Нажми кнопку ниже, чтобы открыть MusicGram:",
                    "reply_markup": {
                        "inline_keyboard": [[
                            {"text": "🎵 Открыть MusicGram", "web_app": {"url": WEBAPP_URL}}
                        ]]
                    },
                },
            )
    except Exception as e:
        print("sendMessage error:", e)


async def tg_polling_loop():
    if not BOT_TOKEN:
        return
    offset = None
    await asyncio.sleep(2)
    await tg_set_menu_button()
    while True:
        try:
            params = {"timeout": 25}
            if offset is not None:
                params["offset"] = offset
            async with httpx.AsyncClient(timeout=35.0) as hc:
                r = await hc.get(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                    params=params,
                )
                data = r.json()
                for upd in data.get("result", []):
                    offset = upd["update_id"] + 1
                    msg = upd.get("message")
                    if not msg:
                        continue
                    text = (msg.get("text") or "").strip()
                    chat_id = msg.get("chat", {}).get("id")
                    if text.startswith("/start") and chat_id:
                        await tg_send_start(chat_id)
        except asyncio.CancelledError:
            break
        except Exception as e:
            print("tg polling error:", e)
            await asyncio.sleep(3)


@app.on_event("startup")
async def on_startup():
    asyncio.create_task(tg_polling_loop())


@app.get("/api/status")
def status():
    return {
        "engine": "yandex-full",
        "yandex_ready": client is not None,
        "yandex_token_set": bool(YANDEX_TOKEN),
        "bot_token_set": bool(BOT_TOKEN),
        "webapp_url": WEBAPP_URL,
    }


@app.get("/api/search")
async def search_songs(q: str):
    results = await run_in_threadpool(do_search, q, 50)
    return {"results": results}


@app.get("/api/stream")
async def stream_audio(track_id: int, request: Request):
    try:
        direct_url = await run_in_threadpool(do_get_direct_url, track_id)

        range_header = request.headers.get("range", "bytes=0-")
        headers = {
            "Range": range_header,
            "User-Agent": "Mozilla/5.0",
        }

        hc = httpx.AsyncClient(timeout=40.0, follow_redirects=True)
        req = hc.build_request("GET", direct_url, headers=headers)
        resp = await hc.send(req, stream=True)

        out_headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": resp.headers.get("content-type", "audio/mpeg"),
            "Access-Control-Allow-Origin": "*",
        }
        if "content-range" in resp.headers:
            out_headers["Content-Range"] = resp.headers["content-range"]
        if "content-length" in resp.headers:
            out_headers["Content-Length"] = resp.headers["content-length"]

        async def stream_gen():
            try:
                async for chunk in resp.aiter_bytes():
                    yield chunk
            finally:
                await resp.aclose()
                await hc.aclose()

        return StreamingResponse(stream_gen(), status_code=resp.status_code, headers=out_headers)
    except Exception as e:
        print("Stream error:", e)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/lyrics")
async def get_lyrics(track_id: int):
    text = await run_in_threadpool(do_get_lyrics, track_id)
    return {"lyrics": text or "Lyrics not found"}


@app.get("/api/artist")
async def get_artist(artist_id: int):
    data = await run_in_threadpool(do_artist, artist_id)
    if not data:
        raise HTTPException(status_code=404, detail="Artist not found")
    return data


@app.get("/api/album")
async def get_album(album_id: int):
    data = await run_in_threadpool(do_album, album_id)
    if not data:
        raise HTTPException(status_code=404, detail="Album not found")
    return data


@app.get("/api/mix")
async def mix_songs(artists: str = ""):
    results = await run_in_threadpool(do_mix, artists)
    return {"results": results}


@app.post("/api/send_to_tg")
async def send_to_tg(payload: dict):
    if not BOT_TOKEN:
        raise HTTPException(status_code=500, detail="BOT_TOKEN not configured")

    track_id = payload.get("track_id")
    title = payload.get("title", "Track")
    artist = payload.get("artist", "Artist")
    chat_id = payload.get("chat_id")

    if not track_id or not chat_id:
        raise HTTPException(status_code=400, detail="track_id and chat_id required")

    try:
        direct_url = await run_in_threadpool(do_get_direct_url, int(track_id))
        async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as hc:
            audio_resp = await hc.get(direct_url, headers={"User-Agent": "Mozilla/5.0"})
            audio_resp.raise_for_status()
            audio_bytes = audio_resp.content

            files = {"audio": (f"{artist} - {title}.mp3", audio_bytes, "audio/mpeg")}
            data = {"chat_id": str(chat_id), "title": title, "performer": artist}
            tg_resp = await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio",
                data=data,
                files=files,
            )
            tg_data = tg_resp.json()
            if not tg_data.get("ok"):
                raise HTTPException(status_code=500, detail=str(tg_data))
            return {"status": "sent"}
    except HTTPException:
        raise
    except Exception as e:
        print("Telegram send error:", e)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/ping")
def ping():
    return {"status": "alive", "engine": "yandex-full"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
