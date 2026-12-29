import os
import time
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
    "speed up", "slowed", "bass boosted"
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


def _search_track_results(q, page=0):
    try:
        res = client.search(q, type_="track", page=page, nocorrect=True)
    except TypeError:
        try:
            res = client.search(q, type_="track", page=page)
        except TypeError:
            res = client.search(q, type_="track")
    tracks_obj = getattr(res, "tracks", None)
    return getattr(tracks_obj, "results", None) or []


def do_search(query, limit=50):
    if not client:
        return []
    q0 = (query or "").strip()
    if not q0:
        return []

    key = q0.lower()
    now = time.time()
    if key in search_cache and now - search_cache[key][0] < 300:
        return search_cache[key][1][:limit]

    out = []
    seen = set()

    def add(d):
        tid = d.get("id")
        if tid and tid not in seen:
            seen.add(tid)
            out.append(d)

    variants = []

    def add_variant(v):
        v = (v or "").strip()
        if v and v.lower() not in [x.lower() for x in variants]:
            variants.append(v)

    add_variant(q0)
    add_variant(q0.replace("&", " и "))
    add_variant(q0.replace("&", " "))
    add_variant(q0.replace(" - ", " "))
    add_variant(q0.replace("ё", "е").replace("Ё", "Е"))

    words = [w.lower().strip(".,!?()[]") for w in q0.replace("&", " ").split()]
    words = [w for w in words if w]

    # 1. direct track search variants, pages
    for v in variants:
        for page in range(0, 3):
            if len(out) >= limit:
                break
            tracks = _search_track_results(v, page)
            if not tracks:
                break
            for t in tracks:
                add(track_to_dict(t))

    # 2. all search
    if len(out) < 15:
        for v in variants[:2]:
            try:
                res = client.search(v, type_="all")
                tracks = getattr(getattr(res, "tracks", None), "results", None) or []
                for t in tracks[:30]:
                    add(track_to_dict(t))
            except Exception as e:
                print("all search err:", e)

    # 3. search by title word
    if len(words) >= 2 and len(out) < 30:
        title_word = words[-1]
        try:
            for page in range(0, 2):
                tracks = _search_track_results(title_word, page)
                if not tracks:
                    break
                for t in tracks:
                    d = track_to_dict(t)
                    full = (d["title"] + " " + d["artist"]).lower()
                    if all(w in full for w in words):
                        add(d)
        except Exception as e:
            print("title search err:", e)

    # 4. artist search + artist tracks
    if len(words) >= 2 and len(out) < 30:
        artist_q = " ".join(words[:-1])
        title_q = words[-1]
        try:
            res = client.search(artist_q, type_="artist")
            artists = getattr(getattr(res, "artists", None), "results", None) or []
            for a in artists[:5]:
                aid = getattr(a, "id", None)
                if not aid:
                    continue
                at = client.artists_tracks(aid)
                tracks = getattr(at, "tracks", None) or []
                for t in tracks:
                    d = track_to_dict(t)
                    full = (d["title"] + " " + d["artist"]).lower()
                    if title_q in d["title"].lower() or all(w in full for w in words):
                        add(d)
                    if len(out) >= limit:
                        break
        except Exception as e:
            print("artist search err:", e)

    # 5. each word separately
    if len(out) < 10:
        for w in words:
            if len(w) < 2:
                continue
            try:
                tracks = _search_track_results(w, 0)
                for t in tracks:
                    d = track_to_dict(t)
                    full = (d["title"] + " " + d["artist"]).lower()
                    if all(x in full for x in words):
                        add(d)
            except Exception:
                pass
            if len(out) >= limit:
                break

    # 6. fallback search all without filters
    if len(out) < 5:
        for v in variants:
            try:
                res = client.search(v)
                tracks = getattr(getattr(res, "tracks", None), "results", None) or []
                for t in tracks[:20]:
                    add(track_to_dict(t))
            except Exception:
                pass

    if len(words) > 1:
        def score(d):
            full = (d["title"] + " " + d["artist"]).lower()
            return sum(1 for w in words if w in full)
        out.sort(key=score, reverse=True)

    res_list = out[:limit]
    search_cache[key] = (now, res_list)
    return res_list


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
        return {"id": artist_id, "name": name, "cover": cover, "tracks": popular_tracks, "albums": albums}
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


def do_mix(seeds_csv, artists_csv):
    if not client:
        return []

    seeds = []
    seen_seeds = set()
    for s in (seeds_csv or "").split(","):
        s = s.strip()
        if s.isdigit():
            sid = int(s)
            if sid not in seen_seeds:
                seen_seeds.add(sid)
                seeds.append(sid)

    out = []
    seen_ids = set(seen_seeds)
    artist_counts = {}

    def is_blacklisted(d):
        full = (d.get("title", "") + " " + d.get("artist", "")).lower()
        return any(b in full for b in MIX_BLACKLIST)

    def add_track(d):
        tid = d.get("id")
        if not tid or tid in seen_ids:
            return False
        if is_blacklisted(d):
            return False
        artist = (d.get("artist") or "").lower()
        if artist_counts.get(artist, 0) >= 2:
            return False
        seen_ids.add(tid)
        artist_counts[artist] = artist_counts.get(artist, 0) + 1
        out.append(d)
        return True

    for sid in seeds[:10]:
        try:
            similar = client.tracks_similar(sid)
            tracks = getattr(similar, "tracks", similar) or []
            if isinstance(tracks, list):
                for t in tracks[:15]:
                    if hasattr(t, "id"):
                        add_track(track_to_dict(t))
        except Exception as e:
            print("tracks_similar error:", e)

    if len(out) < 15:
        artist_list = [a.strip() for a in (artists_csv or "").split(",") if a.strip()]
        for artist in artist_list[:6]:
            tracks = do_search(artist, 10)
            for t in tracks:
                add_track(t)
                if len(out) >= 25:
                    break
            if len(out) >= 25:
                break

    return out[:30]


async def tg_get_me():
    global BOT_USERNAME
    if not BOT_TOKEN:
        return
    try:
        async with httpx.AsyncClient(timeout=10.0) as hc:
            r = await hc.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getMe")
            data = r.json()
            if data.get("ok") and data.get("result", {}).get("username"):
                BOT_USERNAME = data["result"]["username"]
                print("Bot username:", BOT_USERNAME)
    except Exception as e:
        print("getMe error:", e)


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
                        "text": "Open MusicGram",
                        "web_app": {"url": WEBAPP_URL},
                    }
                },
            )
            print("setChatMenuButton:", r.status_code)
    except Exception as e:
        print("setChatMenuButton error:", e)


async def tg_send_start(chat_id):
    try:
        async with httpx.AsyncClient(timeout=15.0) as hc:
            await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": chat_id,
                    "text": "Tap the button below to open MusicGram:",
                    "reply_markup": {
                        "inline_keyboard": [[
                            {"text": "Open MusicGram", "web_app": {"url": WEBAPP_URL}}
                        ]]
                    },
                },
            )
    except Exception as e:
        print("sendMessage error:", e)


async def tg_answer_inline(inline_query_id, query):
    print("Inline query:", query)
    results = []
    if client:
        try:
            tracks = await run_in_threadpool(do_search, query, 15)
            print("Inline found:", len(tracks))
            for t in tracks[:10]:
                try:
                    direct = await run_in_threadpool(do_get_direct_url, t["id"])
                except Exception as e:
                    print("inline direct err:", e)
                    direct = None
                tid = str(t["id"])
                if direct and direct.startswith("http"):
                    results.append({
                        "type": "audio",
                        "id": tid,
                        "audio_url": direct,
                        "title": t["title"],
                        "performer": t["artist"],
                        "caption": f'{t["title"]} - {t["artist"]}',
                        "thumb_url": t.get("cover") or "https://via.placeholder.com/200",
                        "reply_markup": {
                            "inline_keyboard": [[
                                {"text": "Open in MusicGram", "web_app": {"url": WEBAPP_URL}}
                            ]]
                        }
                    })
                else:
                    results.append({
                        "type": "article",
                        "id": tid,
                        "title": t["title"],
                        "description": t["artist"],
                        "thumb_url": t.get("cover") or "https://via.placeholder.com/200",
                        "input_message_content": {"message_text": f'{t["title"]} - {t["artist"]}'},
                        "reply_markup": {
                            "inline_keyboard": [[
                                {"text": "Open in MusicGram", "web_app": {"url": WEBAPP_URL}}
                            ]]
                        }
                    })
        except Exception as e:
            print("inline search error:", e)

    try:
        async with httpx.AsyncClient(timeout=15.0) as hc:
            r = await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/answerInlineQuery",
                json={
                    "inline_query_id": inline_query_id,
                    "results": results,
                    "cache_time": 0,
                    "is_personal": True,
                },
            )
            print("answerInlineQuery:", r.status_code, r.text[:200])
    except Exception as e:
        print("answerInlineQuery error:", e)


async def tg_polling_loop():
    if not BOT_TOKEN:
        return
    offset = None
    await asyncio.sleep(2)
    await tg_set_menu_button()
    while True:
        try:
            params = {"timeout": 25, "allowed_updates": ["message", "inline_query"]}
            if offset is not None:
                params["offset"] = offset
            async with httpx.AsyncClient(timeout=35.0) as hc:
                r = await hc.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates", params=params)
                data = r.json()
                for upd in data.get("result", []):
                    offset = upd["update_id"] + 1
                    if "inline_query" in upd:
                        iq = upd["inline_query"]
                        q = (iq.get("query") or "").strip()
                        if q:
                            asyncio.create_task(tg_answer_inline(iq["id"], q))
                        continue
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
    await tg_get_me()
    asyncio.create_task(tg_polling_loop())


@app.post("/api/room")
async def create_room(payload: dict):
    room_id = uuid.uuid4().hex[:10]
    rooms[room_id] = {
        "state": {
            "track": payload.get("track"),
            "queue": payload.get("queue", []),
            "index": int(payload.get("index", 0) or 0),
            "is_playing": bool(payload.get("is_playing", False)),
            "position": float(payload.get("position", 0.0) or 0.0),
            "updated_at": time.time(),
        },
        "clients": set(),
    }
    bot = BOT_USERNAME or ""
    if not bot:
        raise HTTPException(status_code=500, detail="BOT_USERNAME not initialized")
    link = f"https://t.me/{bot}?startapp=room_{room_id}"
    return {"room_id": room_id, "link": link}


@app.get("/api/room/{room_id}")
async def get_room(room_id: str):
    room = rooms.get(room_id)
    if not room:
        raise HTTPException(status_code=404, detail="Room not found")
    st = dict(room["state"])
    if st.get("is_playing"):
        st["position"] = float(st.get("position", 0.0)) + (time.time() - st.get("updated_at", time.time()))
    st["updated_at"] = time.time()
    return {"room_id": room_id, "state": st, "clients": len(room["clients"])}


@app.websocket("/ws/{room_id}")
async def ws_room(websocket: WebSocket, room_id: str):
    await websocket.accept()
    room = rooms.get(room_id)
    if not room:
        await websocket.send_json({"type": "error", "message": "Room not found"})
        await websocket.close()
        return

    room["clients"].add(websocket)
    st = dict(room["state"])
    if st.get("is_playing"):
        st["position"] = float(st.get("position", 0.0)) + (time.time() - st.get("updated_at", time.time()))
    st["updated_at"] = time.time()
    await websocket.send_json({"type": "state", "state": st, "clients": len(room["clients"])})

    for ws in list(room["clients"]):
        try:
            await ws.send_json({"type": "clients", "clients": len(room["clients"])})
        except Exception:
            room["clients"].discard(ws)

    try:
        while True:
            data = await websocket.receive_json()
            mtype = data.get("type")
            if mtype == "state_update":
                st2 = data.get("state") or {}
                room["state"].update({
                    "track": st2.get("track", room["state"]["track"]),
                    "queue": st2.get("queue", room["state"]["queue"]),
                    "index": int(st2.get("index", room["state"]["index"])),
                    "is_playing": bool(st2.get("is_playing", room["state"]["is_playing"])),
                    "position": float(st2.get("position", room["state"]["position"])),
                    "updated_at": time.time(),
                })
                for ws in list(room["clients"]):
                    if ws is websocket:
                        continue
                    try:
                        await ws.send_json({"type": "state", "state": room["state"], "clients": len(room["clients"])})
                    except Exception:
                        room["clients"].discard(ws)
            elif mtype == "ping":
                await websocket.send_json({"type": "pong", "t": time.time()})
    except WebSocketDisconnect:
        pass
    except Exception as e:
        print("ws error:", e)
    finally:
        room["clients"].discard(websocket)
        for ws in list(room["clients"]):
            try:
                await ws.send_json({"type": "clients", "clients": len(room["clients"])})
            except Exception:
                room["clients"].discard(ws)


@app.get("/")
def root():
    return {"status": "ok", "engine": "yandex-full", "docs": "/docs", "status_endpoint": "/api/status"}


@app.get("/api/status")
def status():
    return {
        "engine": "yandex-full",
        "yandex_ready": client is not None,
        "yandex_token_set": bool(YANDEX_TOKEN),
        "bot_token_set": bool(BOT_TOKEN),
        "bot_username": BOT_USERNAME or "",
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
        headers = {"Range": range_header, "User-Agent": "Mozilla/5.0"}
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
async def mix_songs(seeds: str = "", artists: str = ""):
    results = await run_in_threadpool(do_mix, seeds, artists)
    return {"results": results}


@app.post("/api/send_to_tg")
async def send_to_tg(payload: dict):
    if not BOT_TOKEN:
        raise HTTPException(status_code=500, detail="BOT_TOKEN not configured")
    track_id = payload.get("track_id")
    title = payload.get("title", "Track")
    artist = payload.get("artist", "Artist")
    cover = payload.get("cover", "")
    chat_id = payload.get("chat_id")
    duration = payload.get("duration")
    if not track_id or not chat_id:
        raise HTTPException(status_code=400, detail="track_id and chat_id required")
    try:
        direct_url = await run_in_threadpool(do_get_direct_url, int(track_id))
        async with httpx.AsyncClient(timeout=120.0, follow_redirects=True) as hc:
            audio_resp = await hc.get(direct_url, headers={"User-Agent": "Mozilla/5.0"})
            audio_resp.raise_for_status()
            audio_bytes = audio_resp.content
            print(f"Sending audio to {chat_id}, size={len(audio_bytes)} bytes")

            files = {"audio": (f"{artist} - {title}.mp3", audio_bytes, "audio/mpeg")}
            if cover and cover.startswith("http"):
                try:
                    th_resp = await hc.get(cover)
                    if th_resp.status_code == 200:
                        files["thumbnail"] = ("cover.jpg", th_resp.content, "image/jpeg")
                except Exception:
                    pass

            data = {"chat_id": str(chat_id), "title": title, "performer": artist}
            if duration:
                try:
                    data["duration"] = int(duration)
                except Exception:
                    pass
            tg_resp = await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio",
                data=data,
                files=files,
            )
            tg_data = tg_resp.json()
            print("sendAudio response:", tg_data)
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
