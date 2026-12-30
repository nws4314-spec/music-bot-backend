import os
import time
import json
import asyncio
import secrets
from typing import Optional, List, Dict, Any

import httpx
from fastapi import FastAPI, Request, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from yandex_music import Client


# ================== CONFIG ==================
BOT_TOKEN = os.getenv("BOT_TOKEN", "<BOT_TOKEN>")
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://nws4314-spec.github.io/MusicGram/")
PUBLIC_BACKEND = os.getenv("PUBLIC_BACKEND", "https://uniquely-venerated-hermit.cloudpub.ru")
YANDEX_TOKEN_FILE = "yandex_token.txt"

MIX_BLACKLIST = [
    "music boy", "shade", "meme", "prikol",
    "phonk", "drift", "nightcore",
    "speed up", "slowed", "bass boosted",
]


# ================== YANDEX INIT ==================
def _load_yandex_token() -> str:
    try:
        with open(YANDEX_TOKEN_FILE, "r", encoding="utf-8") as f:
            return f.read().strip()
    except Exception as e:
        print("yandex token read err:", e)
        return ""


YANDEX_TOKEN = _load_yandex_token()
client: Optional[Client] = None
try:
    if YANDEX_TOKEN:
        client = Client(YANDEX_TOKEN).init()
        print("Yandex client initialized")
    else:
        print("No yandex token in file")
except Exception as e:
    print("Yandex init err:", e)


# ================== APP ==================
app = FastAPI(title="MusicGram")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

BOT_USERNAME = ""
stream_cache: Dict[str, Dict[str, Any]] = {}
rooms: Dict[str, Dict[str, Any]] = {}


# ================== HELPERS ==================
def _track_to_dict(t: Any) -> Dict[str, Any]:
    artists: List[str] = []
    artist_ids: List[str] = []
    try:
        for a in (getattr(t, "artists", None) or []):
            if getattr(a, "name", None):
                artists.append(a.name)
            if getattr(a, "id", None):
                artist_ids.append(str(a.id))
    except Exception:
        pass

    cover = ""
    try:
        cu = getattr(t, "cover_uri", None)
        if cu:
            cover = "https://" + cu.replace("%%", "400x400")
    except Exception:
        pass

    album_id = ""
    album_name = ""
    try:
        albums = getattr(t, "albums", None) or []
        if len(albums) > 0:
            a0 = albums[0]
            album_id = str(a0.id) if getattr(a0, "id", None) else ""
            album_name = a0.title if getattr(a0, "title", None) else ""
    except Exception:
        pass

    return {
        "id": str(t.id) if getattr(t, "id", None) else "",
        "title": t.title if getattr(t, "title", None) else "",
        "artist": ", ".join(artists),
        "artists": artists,
        "artist_id": artist_ids[0] if artist_ids else "",
        "album": album_name,
        "album_id": album_id,
        "cover": cover,
        "duration_ms": t.duration_ms if getattr(t, "duration_ms", None) else 0,
    }


async def get_stream_url(track_id: str) -> Optional[str]:
    now = time.time()
    cached = stream_cache.get(track_id)
    if cached and cached.get("exp", 0) > now + 60:
        return cached["url"]
    if client is None:
        return None
    try:
        tracks = client.tracks([track_id])
        if not tracks:
            return None
        info = tracks[0].get_download_info()
        if not info:
            return None
        best = None
        for item in info:
            codec = getattr(item, "codec", "")
            br = getattr(item, "bitrate_in_kbps", 0) or 0
            if codec == "mp3":
                if best is None or br > best[1]:
                    best = (item, br)
        chosen = best[0] if best else info[0]
        url = chosen.get_direct_link()
        if not url:
            return None
        stream_cache[track_id] = {"url": url, "exp": now + 600}
        return url
    except Exception as e:
        print("get_stream_url err:", e)
        return None


def do_mix(seeds_csv: str, artists_csv: str, exclude_csv: str = "") -> List[Dict[str, Any]]:
    if client is None:
        return []

    seeds = [s.strip() for s in seeds_csv.split(",") if s.strip()][:10]
    user_artists = set(a.strip().lower() for a in artists_csv.split(",") if a.strip())
    blacklist_ids = set(s.strip() for s in exclude_csv.split(",") if s.strip())

    hits: Dict[str, int] = {}
    meta: Dict[str, Any] = {}

    # 1) tracks_similar for each seed
    for sid in seeds:
        try:
            sim = client.tracks_similar(sid, limit=30)
            if sim and getattr(sim, "similar_tracks", None):
                for st in sim.similar_tracks:
                    tid = str(st.id)
                    hits[tid] = hits.get(tid, 0) + 1
                    meta[tid] = st
        except Exception as e:
            print("tracks_similar err for", sid, ":", e)

    filtered: List[Any] = []
    for tid, count in hits.items():
        if tid in blacklist_ids:
            continue
        t = meta.get(tid)
        if not t:
            continue
        full = ((getattr(t, "title", "") or "") + " " +
                (t.artists[0].name if getattr(t, "artists", None) and t.artists else "")).lower()
        if any(b in full for b in MIX_BLACKLIST):
            continue
        artist_match = False
        for a in (getattr(t, "artists", None) or []):
            if (getattr(a, "name", "") or "").lower() in user_artists:
                artist_match = True
                break
        if artist_match or count >= 2:
            filtered.append((count, t))

    filtered.sort(key=lambda x: -x[0])

    # 3) fallback - search by user artists
    if len(filtered) < 10:
        for artist in list(user_artists)[:6]:
            try:
                res = client.search(artist, type_="track")
                if res and getattr(res, "tracks", None) and res.tracks.results:
                    for t in res.tracks.results[:8]:
                        tid = str(t.id)
                        if tid in blacklist_ids or tid in hits:
                            continue
                        full = ((getattr(t, "title", "") or "") + " " +
                                (t.artists[0].name if getattr(t, "artists", None) and t.artists else "")).lower()
                        if any(b in full for b in MIX_BLACKLIST):
                            continue
                        hits[tid] = 1
                        meta[tid] = t
                        filtered.append((1, t))
            except Exception as e:
                print("fallback search err:", e)

    # 4) dedup + max 2 per artist
    result: List[Dict[str, Any]] = []
    seen_ids = set()
    artist_count: Dict[str, int] = {}
    for count, t in filtered:
        tid = str(t.id)
        if tid in seen_ids:
            continue
        seen_ids.add(tid)
        main_artist = (t.artists[0].name if getattr(t, "artists", None) and t.artists else "").lower()
        if artist_count.get(main_artist, 0) >= 2:
            continue
        artist_count[main_artist] = artist_count.get(main_artist, 0) + 1
        result.append(_track_to_dict(t))
        if len(result) >= 30:
            break
    return result


# ================== API ==================
@app.get("/api/status")
async def api_status():
    return {
        "engine": "yandex-full",
        "yandex_ready": client is not None,
        "bot_username": BOT_USERNAME,
    }


@app.get("/api/search")
async def api_search(q: str, limit: int = 30):
    if client is None:
        return {"results": []}
    out: List[Dict[str, Any]] = []
    seen = set()

    def add(list_of_tracks, cap=None):
        added = 0
        for t in list_of_tracks:
            tid = str(t.id)
            if tid in seen:
                continue
            seen.add(tid)
            out.append(_track_to_dict(t))
            added += 1
            if cap and added >= cap:
                break
            if len(out) >= limit:
                break

    # 1) exact
    try:
        r = client.search(q, type_="track", limit=limit)
        if r and getattr(r, "tracks", None) and r.tracks.results:
            add(r.tracks.results)
            if len(out) >= limit:
                return {"results": out}
    except Exception as e:
        print("direct search err:", e)

    # 2) last word
    if len(out) < 5:
        words = [w for w in q.split() if w]
        if len(words) > 1:
            try:
                r = client.search(words[-1], type_="track", limit=10)
                if r and getattr(r, "tracks", None) and r.tracks.results:
                    add(r.tracks.results[:10])
            except Exception as e:
                print("word search err:", e)

    # 3) artist + artist tracks
    if len(out) < 5:
        try:
            ar = client.search(q, type_="artist", limit=3)
            if ar and getattr(ar, "artists", None) and ar.artists.results:
                for a in ar.artists.results[:2]:
                    try:
                        tr = client.artists_tracks(a.id)
                        if tr and getattr(tr, "tracks", None):
                            add(tr.tracks[:10])
                    except Exception as e:
                        print("artist tracks err:", e)
        except Exception as e:
            print("artist search err:", e)

    # 4) word combinations
    if len(out) < 5:
        words = [w for w in q.split() if w]
        if len(words) > 2:
            for i in range(len(words)):
                sub = " ".join(words[:i] + words[i + 1:])
                if not sub:
                    continue
                try:
                    r = client.search(sub, type_="track", limit=5)
                    if r and getattr(r, "tracks", None) and r.tracks.results:
                        add(r.tracks.results[:5])
                except Exception:
                    pass
                if len(out) >= limit:
                    break

    return {"results": out}


@app.get("/api/search_artists")
async def api_search_artists(q: str, limit: int = 5):
    if client is None:
        return {"artists": []}
    out: List[Dict[str, Any]] = []
    try:
        r = client.search(q, type_="artist", limit=limit)
        if r and getattr(r, "artists", None) and r.artists.results:
            for a in r.artists.results[:limit]:
                cover = ""
                try:
                    if getattr(a, "cover", None) and getattr(a.cover, "uri", None):
                        cover = "https://" + a.cover.uri.replace("%%", "400x400")
                except Exception:
                    pass
                out.append({
                    "id": str(a.id) if getattr(a, "id", None) else "",
                    "name": a.name if getattr(a, "name", None) else "",
                    "cover": cover,
                    "genres": list(getattr(a, "genres", []) or [])[:3],
                })
    except Exception as e:
        print("search_artists err:", e)
    return {"artists": out}


@app.get("/api/stream")
async def api_stream(track_id: str, request: Request):
    url = await get_stream_url(track_id)
    if not url:
        raise HTTPException(404, "track not found")
    headers = {}
    rng = request.headers.get("range")
    if rng:
        headers["Range"] = rng
    hc = httpx.AsyncClient(timeout=30)
    req = hc.build_request("GET", url, headers=headers)
    resp = await hc.send(req, stream=True)
    resp_headers = {}
    for h in ("content-type", "content-length", "content-range", "accept-ranges", "cache-control"):
        if h in resp.headers:
            resp_headers[h] = resp.headers[h]

    async def gen():
        try:
            async for chunk in resp.aiter_bytes(chunk_size=8192):
                yield chunk
        finally:
            await resp.aclose()
            await hc.aclose()

    return StreamingResponse(
        gen(),
        status_code=resp.status_code,
        headers=resp_headers,
        media_type="audio/mpeg",
    )


@app.get("/api/lyrics")
async def api_lyrics(track_id: str):
    if client is None:
        return {"lyrics": ""}
    try:
        tracks = client.tracks([track_id])
        if not tracks:
            return {"lyrics": ""}
        track = tracks[0]
        try:
            lyr = track.get_lyrics("LRC")
            if lyr and getattr(lyr, "text", None):
                return {"lyrics": lyr.text}
        except Exception:
            pass
        try:
            lyr = track.get_lyrics()
            if lyr and getattr(lyr, "text", None):
                return {"lyrics": lyr.text}
        except Exception:
            pass
        return {"lyrics": ""}
    except Exception as e:
        print("lyrics err:", e)
        return {"lyrics": ""}


@app.get("/api/artist")
async def api_artist(artist_id: str):
    if client is None:
        return {"error": "no client"}
    try:
        info = client.artists_brief_info(artist_id)
        if not info:
            return {"error": "not found"}
        brief = info[0]
        artist = brief.artist

        photo = ""
        try:
            if getattr(artist, "cover", None) and getattr(artist.cover, "uri", None):
                photo = "https://" + artist.cover.uri.replace("%%", "600x600")
        except Exception:
            pass

        tracks = []
        try:
            for t in (getattr(brief, "popular_tracks", None) or [])[:15]:
                tracks.append(_track_to_dict(t))
        except Exception as e:
            print("artist tracks err:", e)

        albums = []
        try:
            for al in (getattr(brief, "albums", None) or [])[:12]:
                year = ""
                if getattr(al, "release_date", None):
                    year = str(al.release_date)[:4]
                ac = ""
                if getattr(al, "cover_uri", None):
                    ac = "https://" + al.cover_uri.replace("%%", "400x400")
                albums.append({
                    "id": str(al.id) if getattr(al, "id", None) else "",
                    "title": al.title if getattr(al, "title", None) else "",
                    "year": year,
                    "cover": ac,
                })
        except Exception as e:
            print("artist albums err:", e)

        return {
            "id": str(artist.id) if getattr(artist, "id", None) else artist_id,
            "name": artist.name if getattr(artist, "name", None) else "",
            "photo": photo,
            "tracks": tracks,
            "albums": albums,
        }
    except Exception as e:
        print("artist err:", e)
        return {"error": str(e)}


@app.get("/api/album")
async def api_album(album_id: str):
    if client is None:
        return {"error": "no client"}
    try:
        album = client.albums_with_tracks(album_id)
        if not album:
            return {"error": "not found"}

        cover = ""
        if getattr(album, "cover_uri", None):
            cover = "https://" + album.cover_uri.replace("%%", "600x600")

        artists_list = []
        for a in (getattr(album, "artists", None) or []):
            artists_list.append({
                "id": str(a.id) if getattr(a, "id", None) else "",
                "name": a.name if getattr(a, "name", None) else "",
            })
        artist_names = ", ".join(x["name"] for x in artists_list if x["name"])

        year = ""
        if getattr(album, "release_date", None):
            year = str(album.release_date)[:4]

        tracks = []
        for vol in (getattr(album, "volumes", None) or []):
            for t in vol:
                td = _track_to_dict(t)
                if cover and not td.get("cover"):
                    td["cover"] = cover
                tracks.append(td)

        return {
            "id": str(album.id) if getattr(album, "id", None) else album_id,
            "title": album.title if getattr(album, "title", None) else "",
            "artist": artist_names,
            "artists": artists_list,
            "cover": cover,
            "year": year,
            "tracks": tracks,
        }
    except Exception as e:
        print("album err:", e)
        return {"error": str(e)}


@app.get("/api/mix")
async def api_mix(seeds: str = "", artists: str = "", exclude: str = ""):
    return {"results": do_mix(seeds, artists, exclude)}


class SendToTgReq(BaseModel):
    track_id: str
    title: str = ""
    artist: str = ""
    cover: str = ""
    duration: int = 0
    chat_id: int


@app.post("/api/send_to_tg")
async def api_send_to_tg(req: SendToTgReq):
    if not BOT_TOKEN:
        return {"error": "no bot token"}
    url = await get_stream_url(req.track_id)
    if not url:
        return {"error": "no stream"}
    payload = {
        "chat_id": req.chat_id,
        "audio": url,
        "title": req.title,
        "performer": req.artist,
        "duration": req.duration,
    }
    if req.cover:
        payload["thumbnail"] = req.cover
    print("Sending audio to", req.chat_id, "-", req.title, "/", req.artist)
    try:
        async with httpx.AsyncClient(timeout=30) as hc:
            r = await hc.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio", json=payload)
            data = r.json()
            print("sendAudio response:", data)
            return {"ok": bool(data.get("ok", False))}
    except Exception as e:
        print("sendAudio err:", e)
        return {"error": str(e)}


# ================== ROOMS ==================
@app.post("/api/room")
async def api_create_room():
    room_id = secrets.token_urlsafe(6)
    rooms[room_id] = {"clients": [], "state": None}
    return {"room_id": room_id}


@app.get("/api/room/{room_id}")
async def api_get_room(room_id: str):
    if room_id not in rooms:
        return {"error": "not found"}
    r = rooms[room_id]
    return {"room_id": room_id, "count": len(r["clients"]), "state": r["state"]}


@app.websocket("/ws/{room_id}")
async def ws_room(websocket: WebSocket, room_id: str):
    await websocket.accept()
    if room_id not in rooms:
        rooms[room_id] = {"clients": [], "state": None}
    rooms[room_id]["clients"].append(websocket)
    room = rooms[room_id]

    # broadcast count
    count = len(room["clients"])
    for c in room["clients"]:
        try:
            await c.send_json({"type": "count", "count": count})
        except Exception:
            pass
    if room["state"]:
        try:
            await websocket.send_json({"type": "state", **room["state"]})
        except Exception:
            pass

    try:
        while True:
            data = await websocket.receive_json()
            if data.get("type") == "state":
                room["state"] = data
                for c in room["clients"]:
                    if c is not websocket:
                        try:
                            await c.send_json(data)
                        except Exception:
                            pass
    except WebSocketDisconnect:
        if websocket in room["clients"]:
            room["clients"].remove(websocket)
        count = len(room["clients"])
        for c in room["clients"]:
            try:
                await c.send_json({"type": "count", "count": count})
            except Exception:
                pass
    except Exception as e:
        print("ws err:", e)
        if websocket in room["clients"]:
            room["clients"].remove(websocket)


# ================== TELEGRAM BOT ==================
async def tg_get_me():
    global BOT_USERNAME
    try:
        async with httpx.AsyncClient(timeout=10) as hc:
            r = await hc.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getMe")
            data = r.json()
            if data.get("ok"):
                BOT_USERNAME = data["result"].get("username", "")
                print("Bot username:", BOT_USERNAME)
    except Exception as e:
        print("getMe err:", e)


async def set_chat_menu_button():
    try:
        async with httpx.AsyncClient(timeout=10) as hc:
            await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/setChatMenuButton",
                json={
                    "menu_button": {
                        "type": "web_app",
                        "text": "MusicGram",
                        "web_app": {"url": WEBAPP_URL},
                    }
                },
            )
    except Exception as e:
        print("setChatMenuButton err:", e)


async def answer_inline(iq: Dict[str, Any]):
    q = iq.get("query", "") or ""
    iq_id = iq.get("id")
    results: List[Dict[str, Any]] = []
    if q and client is not None:
        try:
            r = client.search(q, type_="track", limit=5)
            if r and getattr(r, "tracks", None) and r.tracks.results:
                for t in r.tracks.results[:5]:
                    title = t.title if getattr(t, "title", None) else ""
                    performer = t.artists[0].name if getattr(t, "artists", None) and t.artists else ""
                    thumb = ""
                    try:
                        if getattr(t, "cover_uri", None):
                            thumb = "https://" + t.cover_uri.replace("%%", "200x200")
                    except Exception:
                        pass
                    results.append({
                        "type": "audio",
                        "id": str(t.id),
                        "audio_url": f"{PUBLIC_BACKEND}/api/stream?track_id={t.id}",
                        "title": title,
                        "performer": performer,
                        "duration": int((getattr(t, "duration_ms", 0) or 0) / 1000),
                        "thumb_url": thumb,
                        "thumb_mime_type": "image/jpeg",
                    })
        except Exception as e:
            print("inline search err:", e)
    try:
        async with httpx.AsyncClient(timeout=10) as hc:
            r = await hc.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/answerInlineQuery",
                json={
                    "inline_query_id": iq_id,
                    "results": results,
                    "cache_time": 0,
                    "is_personal": True,
                },
            )
            print("answerInlineQuery:", r.status_code)
    except Exception as e:
        print("answer inline err:", e)


async def handle_update(upd: Dict[str, Any]):
    if "message" in upd:
        msg = upd["message"]
        text = msg.get("text", "") or ""
        chat_id = msg.get("chat", {}).get("id")
        if text.startswith("/start") and chat_id:
            try:
                async with httpx.AsyncClient(timeout=10) as hc:
                    await hc.post(
                        f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                        json={
                            "chat_id": chat_id,
                            "text": "MusicGram: привет! Открой приложение кнопкой ниже.",
                            "reply_markup": {
                                "inline_keyboard": [[
                                    {"text": "Открыть MusicGram", "web_app": {"url": WEBAPP_URL}}
                                ]]
                            },
                        },
                    )
            except Exception as e:
                print("send start err:", e)
    elif "inline_query" in upd:
        print("Inline query:", upd["inline_query"].get("query"))
        await answer_inline(upd["inline_query"])


async def poll_bot():
    offset = 0
    while True:
        try:
            async with httpx.AsyncClient(timeout=60) as hc:
                r = await hc.get(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                    params={
                        "offset": offset,
                        "timeout": 30,
                        "allowed_updates": ["message", "inline_query"],
                    },
                )
                data = r.json()
                if data.get("ok"):
                    for upd in data.get("result", []):
                        offset = upd["update_id"] + 1
                        try:
                            await handle_update(upd)
                        except Exception as e:
                            print("handle update err:", e)
        except Exception as e:
            print("poll err:", e)
            await asyncio.sleep(5)


# ================== STARTUP ==================
@app.on_event("startup")
async def on_startup():
    await tg_get_me()
    await set_chat_menu_button()
    asyncio.create_task(poll_bot())
    print("Startup complete")
