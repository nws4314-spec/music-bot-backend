import os
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.concurrency import run_in_threadpool
from vkpymusic import Service, TokenReceiver

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- ИНИЦИАЛИЗАЦИЯ VK ---
# В продакшене лучше задать VK_TOKEN и VK_USER_AGENT в переменных окружения
VK_TOKEN = os.getenv("VK_TOKEN")
VK_USER_AGENT = os.getenv("VK_USER_AGENT")

if VK_TOKEN and VK_USER_AGENT:
    service = Service(VK_USER_AGENT, VK_TOKEN)
else:
    # Запасной вариант — авторизация через логин/пароль (для локального теста)
    # При первом запуске вызовет TokenReceiver (нужен ввод телефона/пароля/SMS)
    print("VK_TOKEN not set. Trying to use TokenReceiver (interactive)...")
    # Для простоты закомментируем интерактивный ввод, чтобы сервер не висел
    # В реальной ситуации лучше использовать готовый токен
    service = None
    print("WARNING: VK service not initialized. Set VK_TOKEN and VK_USER_AGENT.")

def search_vk(query: str, limit: int = 20):
    if not service:
        return []
    try:
        songs = service.search_songs_by_text(query, limit)
        results = []
        for song in songs:
            results.append({
                "id": song.id,
                "title": song.title,
                "artist": song.artist,
                "album": song.album if hasattr(song, 'album') else 'VK',
                "cover": song.cover_url if hasattr(song, 'cover_url') else "",
                "url": song.url,  # прямая ссылка на mp3
                "lyrics_id": getattr(song, 'lyrics_id', None),
                "duration_ms": getattr(song, 'duration', 0) * 1000
            })
        return results
    except Exception as e:
        print(f"VK search error: {e}")
        return []

@app.get("/api/search")
async def search_songs(q: str, limit: int = 20):
    results = await run_in_threadpool(search_vk, q, limit)
    return {"results": results}

@app.get("/api/lyrics")
async def get_lyrics(lyrics_id: int):
    if not service:
        raise HTTPException(status_code=500, detail="VK not initialized")
    try:
        lyrics = service.get_lyrics(lyrics_id)
        return {"lyrics": lyrics}
    except Exception as e:
        print(f"Lyrics error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/stream")
async def stream_audio(url: str, request: Request):
    try:
        range_header = request.headers.get("range", "bytes=0-")
        client = httpx.AsyncClient(timeout=30.0)
        req = client.build_request("GET", url, headers={"Range": range_header})
        resp = await client.send(req, stream=True)

        headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": "audio/mpeg",
            "Access-Control-Allow-Origin": "*"
        }
        if "content-range" in resp.headers:
            headers["Content-Range"] = resp.headers["content-range"]
        if "content-length" in resp.headers:
            headers["Content-Length"] = resp.headers["content-length"]

        async def stream_generator():
            try:
                async for chunk in resp.aiter_bytes():
                    yield chunk
            finally:
                await resp.aclose()
                await client.aclose()

        return StreamingResponse(stream_generator(), status_code=resp.status_code, headers=headers)
    except Exception as e:
        print(f"Stream error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/ping")
def ping():
    return {"status": "alive"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
