import os
import time
import json
import uuid
import asyncio
import httpx
from typing import Dict
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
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

BOT_TOKEN = os.getenv("BOT_TOKEN", "9115670177:AAGHG9IrgvtXWWtT9p1tIhvqeK88SBypmQQ")
BOT_USERNAME = os.getenv("BOT_USERNAME", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://nws4314-spec.github.io/MusicGram/")
PUBLIC_BACKEND = os.getenv("PUBLIC_BACKEND", "https://uniquely-venerated-hermit.cloudpub.ru")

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

stream_cache = {}
search_cache = {}
rooms: Dict[str, dict] = {}

MIX_BLACKLIST = [
    "music boy", "шадэ", "shade", "мьюзик бой", "musicboy",
    "meme", "прикол", "phonk", "drift", "nightcore",
    "speed up", "slowed", "bass boosted",
    "лампочки", "экспонат", "письмо домой",
]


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
    if not track:
        return None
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

    return {
        "id": str(getattr(track, "id", "")),
        "title": getattr(track, "title", "") or "Unknown",
        "artist": artist_names,
        "artist_id": main_artist_id,
        "album": album_title,
        "album_id": album_id,
        "cover": cover_url(cover),
        "duration_ms": getattr(track, "duration_ms", 0) or 0,
    }


# ---------- YANDEX ----------

def _fetch_track(track_id):
    ids_to_try = []
    try:
        ids_to_try.append(int(track_id))
    except Exception:
        pass
    ids_to_try.append(str(track_id))
    for tid in ids_to_try:
        try:
            tracks = client.tracks([tid])
            if tracks:
                return tracks[0]
        except Exception:
            continue
    return None


def get_direct_link(track_id):
    cached = stream_cache.get(track_id)
    if cached and time.time() - cached["t"] < 3600:
        return cached["url"]
    t = _fetch_track(track_id)
    if not t:
        return None
    link = None
    try:
        try:
            infos = t.get_download_info(get_direct_links=True)
        except Exception:
            infos = t.get_download_info()
        for info in infos or []:
            link = getattr(info, "direct_link", None)
            if not link:
                try:
                    link = info.get_direct_link()
                except Exception:
                    link = None
            if link:
                break
    except Exception as e:
        print("direct link err", track_id, e)
    if not link:
        try:
            link = t.get_direct_link()
        except Exception as e:
            print("direct link fallback err", track_id, e)
    if link:
        stream_cache[track_id] = {"url": link, "t": time.time()}
    return link


def do_search(query: str):
    query = (query or "").strip()
    if not query:
        return []
    words = [w for w in query.split() if w]
    if not words:
        return []

    results = []
    seen = set()

    def add_tracks(tracks):
        for t in tracks or []:
            tid = str(getattr(t, "id", ""))
            if tid and tid not in seen:
                seen.add(tid)
                results.append(t)

    try:
        r = client.search(query, type_="track")
        if r and r.tracks and r.tracks.results:
            add_tracks(r.tracks.results)
    except Exception as e:
        print("search step1 err", query, e)

    if len(words) > 1 and len(results) < 10:
        try:
            r = client.search(words[-1], type_="track")
            if r and r.tracks and r.tracks.results:
                add_tracks(r.tracks.results[:15])
        except Exception as e:
            print("search step2 err", e)

    if len(results) < 10:
        try:
            r = client.search(words[0], type_="artist")
            if r and r.artists and r.artists.results:
                aid = r.artists.results[0].id
                try:
                    at = client.artists_tracks(aid)
                    if at and at.tracks:
                        add_tracks(at.tracks[:20])
                except Exception as e:
                    print("artist tracks err", e)
        except Exception as e:
            print("direct search err", e)

    if len(results) < 10 and len(words) > 1:
        for i in range(len(words)):
            for j in range(i + 2, len(words) + 1):
                comb = " ".join(words[i:j])
                if comb == query:
                    continue
                try:
                    r = client.search(comb, type_="track")
                    if r and r.tracks and r.tracks.results:
                        add_tracks(r.tracks.results[:10])
                except Exception as e:
                    print("comb search err", comb, e)

    return results[:40]


def do_mix(seeds_csv, artists_csv, exclude_csv=""):
    seeds = [s.strip() for s in (seeds_csv or "").split(",") if s.strip()]
    user_artists_raw = [a.strip() for a in (artists_csv or "").split(",") if a.strip()]
    user_artists = {a.lower() for a in user_artists_raw}
    exclude = {e.strip() for e in (exclude_csv or "").split(",") if e.strip()}

    if not seeds and not user_artists:
        return []

    hits = {}
    similar_fn = getattr(client, "tracks_similar", None)
    if similar_fn:
        for sid in seeds[:10]:
            similar = None
            try:
                similar = similar_fn(sid, limit=30)
            except Exception as e:
                print("mix similar err", sid, e)
                continue
            for t in similar or []:
                tid = str(getattr(t, "id", ""))
                if not tid or tid in exclude:
                    continue
                t_artists = getattr(t, "artists", []) or []
                artist_lower = (t_artists[0].name.lower()
                                if t_artists and getattr(t_artists[0], "name", None) else "")
                title_lower = (getattr(t, "title", "") or "").lower()
                full = artist_lower + " " + title_lower
                if any(b in full for b in MIX_BLACKLIST):
                    continue
                if tid not in hits:
                    hits[tid] = {"track": t, "count": 0, "artist_lower": artist_lower}
                hits[tid]["count"] += 1

    candidates = []
    for tid, h in hits.items():
        if tid in exclude:
            continue
        is_known_artist = h["artist_lower"] in user_artists
        is_consensus = h["count"] >= 2
        if is_known_artist or is_consensus:
            candidates.append(h["track"])

    if not candidates:
        for a in user_artists_raw[:5]:
            try:
                res = client.search(a, type_="track")
                tracks = getattr(res, "tracks", None)
                results = getattr(tracks, "results", None) or []
                for t in results[:10]:
                    tid = str(getattr(t, "id", ""))
                    if not tid or tid in exclude:
                        continue
                    t_artists = getattr(t, "artists", []) or []
                    artist_lower = (t_artists[0].name.lower()
                                    if t_artists and getattr(t_artists[0], "name", None) else "")
                    title_lower = (getattr(t, "title", "") or "").lower()
                    full = artist_lower + " " + title_lower
                    if any(b in full for b in MIX_BLACKLIST):
                        continue
                    if artist_lower in user_artists:
                        candidates.append(t)
            except Exception as e:
                print("mix artist fallback err", a, e)

    out, seen_tid, per_artist = [], set(), {}
    for t in candidates:
        tid = str(getattr(t, "id", ""))
        if not tid or tid in seen_tid:
            continue
        t_artists = getattr(t, "artists", []) or []
        artist_lower = (t_artists[0].name.lower()
                        if t_artists and getattr(t_artists[0], "name", None) else "")
        if per_artist.get(artist_lower, 0) >= 2:
            continue
        per_artist[artist_lower] = per_artist.get(artist_lower, 0) + 1
        seen_tid.add(tid)
        out.append(t)

    return out[:30]


def get_lyrics(track_id):
    t = _fetch_track(track_id)
    if not t:
        return None
    try:
        lyrics = t.get_lyrics()
        if lyrics:
            try:
                text = lyrics.fetch_text()
                if text:
                    return text
            except Exception:
                pass
            txt = getattr(lyrics, "text", None)
            if txt:
                return txt
    except Exception as e:
        print("lyrics err", track_id, e)
    return None


def get_artist(artist_id):
    try:
        artists = client.artists([artist_id])
        if not artists:
            return None
        a = artists[0]
    except Exception as e:
        print("artist err", artist_id, e)
        return None

    albums = []
    try:
        albums_data = client.artists_albums(artist_id)
        if albums_data and getattr(albums_data, "albums", None):
            for al in albums_data.albums[:12]:
                albums.append({
                    "id": al.id,
                    "title": getattr(al, "title", "") or "",
                    "year": getattr(al, "year", None),
                    "cover": cover_url(getattr(al, "cover_uri", None)),
                })
    except Exception as e:
        print("artist albums err", artist_id, e)

    tracks = []
    try:
        at = client.artists_tracks(artist_id)
        if at and getattr(at, "tracks", None):
            for t in at.tracks[:20]:
                d = track_to_dict(t)
                if d:
                    tracks.append(d)
    except Exception as e:
        print("artist tracks err", artist_id, e)

    return {"name": getattr(a, "name", "") or "Artist", "albums": albums, "tracks": tracks}


def get_album(album_id):
    try:
        albums = client.albums([album_id])
        if not albums:
            return None
        al = albums[0]
    except Exception as e:
        print("album err", album_id, e)
        return None

    tracks = []
    try:
        volumes = getattr(al, "volumes", None) or []
        for vol in volumes:
            for t in vol:
                d = track_to_dict(t)
                if d:
                    tracks.append(d)
    except Exception as e:
        print("album tracks err", album_id, e)

    return {"title": getattr(al, "title", "") or "Album", "tracks": tracks}


# ---------- API ----------

@app.get("/api/status")
async def api_status():
    return {
        "engine": "yandex-full" if client else "none",
        "yandex_ready": client is not None,
        "bot_username": BOT_USERNAME,
    }


@app.get("/api/search")
async def api_search(q: str = ""):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    try:
        tracks = await run_in_threadpool(do_search, q)
        return {"results": [track_to_dict(t) for t in tracks if t]}
    except Exception as e:
        print("search err", e)
        raise HTTPException(500, str(e))


@app.get("/api/mix")
async def api_mix(seeds: str = "", artists: str = "", exclude: str = ""):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    try:
        tracks = await run_in_threadpool(do_mix, seeds, artists, exclude)
        return {"results": [track_to_dict(t) for t in tracks if t]}
    except Exception as e:
        print("mix err", e)
        raise HTTPException(500, str(e))


@app.get("/api/lyrics")
async def api_lyrics(track_id: str):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    try:
        text = await run_in_threadpool(get_lyrics, track_id)
        return {"lyrics": text or "Текст не найден"}
    except Exception as e:
        print("lyrics endpoint err", e)
        return {"lyrics": "Текст не найден"}


@app.get("/api/artist")
async def api_artist(artist_id: str):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    try:
        data = await run_in_threadpool(get_artist, artist_id)
        if not data:
            raise HTTPException(404, "not found")
        return data
    except HTTPException:
        raise
    except Exception as e:
        print("artist endpoint err", e)
        raise HTTPException(500, str(e))


@app.get("/api/album")
async def api_album(album_id: str):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    try:
        data = await run_in_threadpool(get_album, album_id)
        if not data:
            raise HTTPException(404, "not found")
        return data
    except HTTPException:
        raise
    except Exception as e:
        print("album endpoint err", e)
        raise HTTPException(500, str(e))


@app.get("/api/stream")
async def api_stream(track_id: str, request: Request):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    link = await run_in_threadpool(get_direct_link, track_id)
    if not link:
        raise HTTPException(404, "No stream link")

    range_header = request.headers.get("range")
    headers = {}
    if range_header:
        headers["Range"] = range_header

    cl = httpx.AsyncClient(timeout=60)
    try:
        req = cl.build_request("GET", link, headers=headers)
        resp = await cl.send(req, stream=True)
    except Exception as e:
        await cl.aclose()
        raise HTTPException(500, f"Stream error: {e}")

    async def gen():
        try:
            async for chunk in resp.aiter_bytes(65536):
                yield chunk
        finally:
            try:
                await resp.aclose()
            except Exception:
                pass
            try:
                await cl.aclose()
            except Exception:
                pass

    out_headers = {}
    for h in ["content-length", "content-range", "accept-ranges"]:
        if h in resp.headers:
            out_headers[h] = resp.headers[h]

    return StreamingResponse(
        gen(),
        status_code=resp.status_code,
        media_type=resp.headers.get("content-type", "audio/mpeg"),
        headers=out_headers,
    )


@app.post("/api/send_to_tg")
async def api_send_to_tg(request: Request):
    if not client:
        raise HTTPException(503, "Yandex not ready")
    data = await request.json()
    track_id = data.get("track_id")
    chat_id = data.get("chat_id")
    title = data.get("title", "Track")
    artist = data.get("artist", "Artist")
    cover = data.get("cover")
    duration = data.get("duration", 0)

    link = await run_in_threadpool(get_direct_link, track_id)
    if not link:
        raise HTTPException(404, "No stream link")

    try:
        async with httpx.AsyncClient(timeout=120) as cl:
            r = await cl.get(link)
            r.raise_for_status()
            audio_bytes = r.content
    except Exception as e:
        raise HTTPException(500, f"Download failed: {e}")

    files = {"audio": ("track.mp3", audio_bytes, "audio/mpeg")}
    form = {
        "chat_id": str(chat_id),
        "title": title,
        "performer": artist,
        "duration": str(int(duration)),
    }

    if cover:
        try:
            async with httpx.AsyncClient(timeout=30) as cl:
                r = await cl.get(cover)
                if r.status_code == 200 and len(r.content) < 200 * 1024:
                    files["thumbnail"] = ("cover.jpg", r.content, "image/jpeg")
        except Exception:
            pass

    print(f"Sending audio to {chat_id}")
    try:
        async with httpx.AsyncClient(timeout=180) as cl:
            r = await cl.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio",
                data=form,
                files=files,
            )
            result = r.json()
            print(f"sendAudio response: {result.get('ok')}")
            if not result.get("ok"):
                raise HTTPException(500, f"TG error: {result}")
            return result
    except httpx.HTTPError as e:
        raise HTTPException(500, str(e))


# ---------- ROOMS ----------

@app.post("/api/room")
async def api_room_create(request: Request):
    data = await request.json()
    room_id = uuid.uuid4().hex[:10]
    rooms[room_id] = {"id": room_id, "state": data, "clients": set()}
    link = f"https://t.me/{BOT_USERNAME}?startapp=room_{room_id}"
    return {"room_id": room_id, "link": link}


@app.get("/api/room/{room_id}")
async def api_room_get(room_id: str):
    room = rooms.get(room_id)
    if not room:
        raise HTTPException(404, "Room not found")
    return {"room_id": room_id, "state": room["state"]}


@app.websocket("/ws/{room_id}")
async def ws_room(websocket: WebSocket, room_id: str):
    room = rooms.get(room_id)
    if not room:
        await websocket.close(code=4404)
        return
    await websocket.accept()
    room["clients"].add(websocket)

    async def broadcast(payload, exclude=None):
        for c in list(room["clients"]):
            if c is exclude:
                continue
            try:
                await c.send_json(payload)
            except Exception:
                pass

    try:
        await websocket.send_json({"type": "clients", "clients": len(room["clients"])})
        await broadcast({"type": "clients", "clients": len(room["clients"])}, exclude=websocket)

        async for msg in websocket.iter_text():
            try:
                data = json.loads(msg)
            except Exception:
                continue
            if data.get("type") == "state_update":
                room["state"] = data.get("state")
                await broadcast(
                    {"type": "state", "state": room["state"], "clients": len(room["clients"])},
                    exclude=websocket,
                )
    except WebSocketDisconnect:
        pass
    except Exception as e:
        print("ws err", e)
    finally:
        room["clients"].discard(websocket)
        await broadcast({"type": "clients", "clients": len(room["clients"])})


# ---------- TELEGRAM ----------

async def tg_get_me():
    global BOT_USERNAME
    if not BOT_TOKEN:
        return
    try:
        async with httpx.AsyncClient(timeout=20) as cl:
            r = await cl.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getMe")
            data = r.json()
            if data.get("ok"):
                BOT_USERNAME = data["result"]["username"]
                print(f"Bot username: {BOT_USERNAME}")
    except Exception as e:
        print("tg_get_me err", e)


async def set_chat_menu_button():
    if not BOT_TOKEN or not WEBAPP_URL:
        return
    try:
        async with httpx.AsyncClient(timeout=20) as cl:
            r = await cl.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/setChatMenuButton",
                json={
                    "menu_button": {
                        "type": "web_app",
                        "text": "MusicGram",
                        "web_app": {"url": WEBAPP_URL},
                    }
                },
            )
            print("setChatMenuButton:", r.text[:200])
    except Exception as e:
        print("setChatMenuButton err", e)


async def send_welcome(chat_id):
    try:
        async with httpx.AsyncClient(timeout=20) as cl:
            await cl.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": "Привет! Открой MusicGram и слушай музыку:",
                    "reply_markup": {
                        "inline_keyboard": [[
                            {"text": "Открыть MusicGram", "web_app": {"url": WEBAPP_URL}}
                        ]]
                    },
                },
            )
    except Exception as e:
        print("welcome err", e)


async def answer_inline(iq):
    query = (iq.get("query") or "").strip()
    iq_id = iq["id"]
    results = []
    if query:
        try:
            tracks = await run_in_threadpool(do_search, query)
            for t in tracks[:20]:
                d = track_to_dict(t)
                if not d:
                    continue
                results.append({
                    "type": "audio",
                    "id": d["id"],
                    "title": d["title"],
                    "performer": d["artist"],
                    "audio_url": f"{PUBLIC_BACKEND}/api/stream?track_id={d['id']}",
                    "audio_duration": int((d.get("duration_ms") or 0) / 1000),
                })
        except Exception as e:
            print("inline search err", e)
    try:
        async with httpx.AsyncClient(timeout=20) as cl:
            r = await cl.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/answerInlineQuery",
                json={
                    "inline_query_id": iq_id,
                    "results": results,
                    "cache_time": 30,
                },
            )
            print(f"answerInlineQuery: {r.status_code}")
    except Exception as e:
        print("inline answer err", e)


last_update_id = 0


async def poll_bot():
    global last_update_id
    while True:
        try:
            async with httpx.AsyncClient(timeout=40) as cl:
                r = await cl.get(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                    params={"offset": last_update_id + 1, "timeout": 25},
                )
                data = r.json()
                if data.get("ok"):
                    for upd in data["result"]:
                        last_update_id = upd["update_id"]
                        if "message" in upd:
                            msg = upd["message"]
                            text = msg.get("text", "") or ""
                            chat_id = msg["chat"]["id"]
                            if text.startswith("/start"):
                                await send_welcome(chat_id)
                        elif "inline_query" in upd:
                            iq = upd["inline_query"]
                            print(f"Inline query: {iq.get('query')}")
                            await answer_inline(iq)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print("poll err", e)
            await asyncio.sleep(3)


bot_task = None


@app.on_event("startup")
async def on_startup():
    global bot_task
    await tg_get_me()
    await set_chat_menu_button()
    if BOT_TOKEN:
        bot_task = asyncio.create_task(poll_bot())


@app.on_event("shutdown")
async def on_shutdown():
    if bot_task:
        bot_task.cancel()
