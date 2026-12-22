import os
import json
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.concurrency import run_in_threadpool
from vkpymusic import Service

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# PUT YOUR TELEGRAM BOT TOKEN HERE OR SET ENV BOT_TOKEN
BOT_TOKEN = os.getenv("BOT_TOKEN", "PUT_BOT_TOKEN_HERE")

VK_TOKEN = os.getenv("VK_TOKEN")
VK_USER_AGENT = os.getenv("VK_USER_AGENT")

creds_file = "vk_creds.json"
if os.path.exists(creds_file):
    try:
        with open(creds_file, "r", encoding="utf-8") as f:
            creds = json.load(f)
            VK_TOKEN = VK_TOKEN or creds.get("token")
            VK_USER_AGENT = VK_USER_AGENT or creds.get("user_agent")
    except Exception as e:
        print("Error reading vk_creds.json:", e)

service = None

try:
    service = Service.parse_config()
    if service:
        print("VK service initialized via parse_config")
except Exception as e:
    print("parse_config failed:", e)
    service = None

if service is None and VK_TOKEN and VK_USER_AGENT:
    try:
        service = Service(VK_USER_AGENT, VK_TOKEN)
        print("VK service initialized from vk_creds.json")
    except Exception as e:
        print("VK init error:", e)
        service = None

if service is None:
    print("WARNING: VK service not initialized. Run vk_login.py first.")


def call_maybe(obj, name):
    val = getattr(obj, name, None)
    if callable(val):
        try:
            return val()
        except Exception:
            return None
    return val


def get_song_url(song):
    for name in ("url", "audio_url", "get_url", "get_audio_url"):
        val = call_maybe(song, name)
        if val:
            return str(val)
    return ""


def get_song_cover(song):
    for name in ("cover_url", "get_cover_url", "picture_url"):
        val = call_maybe(song, name)
        if val:
            return str(val)
    return ""


def get_song_duration(song):
    val = call_maybe(song, "duration")
    try:
        return int(val)
    except Exception:
        return 0


def song_to_dict(song):
    return {
        "id": call_maybe(song, "id"),
        "title": str(call_maybe(song, "title") or "Unknown"),
        "artist": str(call_maybe(song, "artist") or "Unknown"),
        "album": "VK",
        "cover": get_song_cover(song),
        "url": get_song_url(song),
        "lyrics_id": call_maybe(song, "lyrics_id"),
        "duration_ms": get_song_duration(song) * 1000,
    }


def search_vk(query, limit=25):
    if not service:
        return []
    try:
        if hasattr(service, "search_songs_by_text"):
            songs = service.search_songs_by_text(query, limit)
        elif hasattr(service, "search_by_text"):
            songs = service.search_by_text(query, limit)
        else:
            print("No search method in Service")
            return []
        results = []
        for song in songs:
            item = song_to_dict(song)
            if item["url"]:
                results.append(item)
        return results
    except Exception as e:
        print("VK search error:", e)
        return []


@app.get("/api/status")
def status():
    return {
        "engine": "vk-full",
        "vk_ready": service is not None,
        "vk_token_set": bool(VK_TOKEN),
        "vk_user_agent_set": bool(VK_USER_AGENT),
        "bot_token_set": bool(BOT_TOKEN and BOT_TOKEN != "PUT_BOT_TOKEN_HERE"),
    }


@app.get("/api/search")
async def search_songs(q: str):
    results = await run_in_threadpool(search_vk, q, 25)
    return {"results": results}


@app.get("/api/mix")
async def mix_songs(artists: str = ""):
    if not service:
        return {"results": []}
    artist_list = [a.strip() for a in artists.split(",") if a.strip()]
    if not artist_list:
        return {"results": []}
    all_tracks = []
    seen = set()
    for artist in artist_list[:6]:
        tracks = await run_in_threadpool(search_vk, artist, 10)
        for t in tracks:
            key = t.get("id") or t.get("url")
            if key and key not in seen:
                seen.add(key)
                all_tracks.append(t)
    return {"results": all_tracks[:30]}


@app.get("/api/lyrics")
async def get_lyrics(lyrics_id: int):
    if not VK_TOKEN:
        raise HTTPException(status_code=500, detail="VK_TOKEN is not configured")
    text = ""
    try:
        if service and hasattr(service, "get_lyrics") and callable(service.get_lyrics):
            text = service.get_lyrics(lyrics_id) or ""
        else:
            async with httpx.AsyncClient(timeout=15.0) as client:
                r = await client.get(
                    "https://api.vk.com/method/audio.getLyrics",
                    params={"lyrics_id": lyrics_id, "access_token": VK_TOKEN, "v": "5.199"}
                )
                data = r.json()
                text = data.get("response", {}).get("text", "")
        return {"lyrics": text or "Lyrics not found"}
    except Exception as e:
        print("Lyrics error:", e)
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/stream")
async def stream_audio(url: str, request: Request):
    try:
        headers = {"Range": request.headers.get("range", "bytes=0-")}
        if VK_USER_AGENT:
            headers["User-Agent"] = VK_USER_AGENT
        else:
            headers["User-Agent"] = "Mozilla/5.0"
        headers["Referer"] = "https://vk.com/"

        client = httpx.AsyncClient(timeout=40.0, follow_redirects=True)
        req = client.build_request("GET", url, headers=headers)
        resp = await client.send(req, stream=True)

        out_headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": resp.headers.get("content-type", "audio/mpeg"),
            "Access-Control-Allow-Origin": "*",
        }
        if "content-range" in resp.headers:
            out_headers["Content-Range"] = resp.headers["content-range"]
        if "content-length" in resp.headers:
            out_headers["Content-Length"] = resp.headers["content-length"]

        async def stream_generator():
            try:
                async for chunk in resp.aiter_bytes():
                    yield chunk
            finally:
                await resp.aclose()
                await client.aclose()

        return StreamingResponse(stream_generator(), status_code=resp.status_code, headers=out_headers)
    except Exception as e:
        print("Stream error:", e)
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/api/send_to_tg")
async def send_to_tg(payload: dict):
    if not BOT_TOKEN or BOT_TOKEN == "PUT_BOT_TOKEN_HERE":
        raise HTTPException(status_code=500, detail="BOT_TOKEN not configured in main.py")
    url = payload.get("url")
    title = payload.get("title", "Track")
    artist = payload.get("artist", "Artist")
    chat_id = payload.get("chat_id")
    if not url or not chat_id:
        raise HTTPException(status_code=400, detail="url and chat_id are required")
    try:
        headers = {"Referer": "https://vk.com/"}
        if VK_USER_AGENT:
            headers["User-Agent"] = VK_USER_AGENT
        else:
            headers["User-Agent"] = "Mozilla/5.0"
        async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as client:
            audio_resp = await client.get(url, headers=headers)
            audio_resp.raise_for_status()
            audio_bytes = audio_resp.content
            files = {"audio": (f"{artist} - {title}.mp3", audio_bytes, "audio/mpeg")}
            data = {"chat_id": str(chat_id), "title": title, "performer": artist}
            tg_resp = await client.post(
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
    return {"status": "alive", "engine": "vk-full"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
