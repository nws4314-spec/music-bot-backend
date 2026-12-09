import os
import yt_dlp
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.concurrency import run_in_threadpool

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

url_cache = {}

def search_soundcloud(q: str):
    ydl_opts = {
        'quiet': True,
        'extract_flat': True,
        'default_search': 'scsearch10', # Ищем 10 треков в SoundCloud
        'noplaylist': True,
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(q, download=False)
            results = []
            for entry in info.get('entries', []):
                if entry:
                    # В SoundCloud обложек часто нет, ставим заглушку
                    thumbnail = entry.get('thumbnails')
                    cover = thumbnail[-1].get('url') if thumbnail else "https://via.placeholder.com/600?text=SoundCloud"
                    
                    results.append({
                        "id": entry.get('id'),
                        "title": entry.get('title'),
                        "artist": entry.get('uploader', 'Unknown Artist'),
                        "album": "SoundCloud",
                        "cover": cover,
                        "url": entry.get('webpage_url'), # Ссылка на страницу трека
                        "duration_ms": entry.get('duration', 0) * 1000
                    })
            return results
    except Exception as e:
        print(f"Search Error: {e}")
        return []

def extract_stream_url(track_url):
    if track_url in url_cache:
        return url_cache[track_url]
        
    ydl_opts = {
        'format': 'bestaudio/best',
        'quiet': True,
        'noplaylist': True,
        'nocheckcertificate': True,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(track_url, download=False)
        audio_url = info['url']
        url_cache[track_url] = audio_url
        return audio_url

@app.get("/api/search")
async def search_songs(q: str):
    results = await run_in_threadpool(search_soundcloud, q)
    return {"results": results}

@app.get("/api/stream")
async def stream_audio(url: str, request: Request):
    try:
        print(f"Streaming from SoundCloud: {url}")
        
        # Получаем прямую ссылку на аудио
        audio_url = await run_in_threadpool(extract_stream_url, url)

        req_headers = {"Range": request.headers.get("range", "bytes=0-")}
        client = httpx.AsyncClient(timeout=30.0)
        req = client.build_request("GET", audio_url, headers=req_headers)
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
        print(f"Stream Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/ping")
def ping():
    return {"status": "alive"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
