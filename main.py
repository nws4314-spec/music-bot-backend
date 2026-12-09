import os
import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from fastapi.concurrency import run_in_threadpool
import re

# Импортируем наш новый парсер
from pars_hitmotop.entered_tracks import EnteredTrack

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- НОВАЯ ФУНКЦИЯ ПОИСКА ЧЕРЕЗ HITMO ---
def search_hitmo(query: str):
    try:
        # Ищем 15 треков по запросу
        result = EnteredTrack(query, 15)
        
        tracks = []
        for track in result:
            # Пропускаем треки без прямой ссылки
            if not track.direct_download_link:
                continue
                
            # Очищаем название от лишнего мусора для красоты
            clean_title = re.sub(r'[\(\[].*?[\)\]]', '', track.get_title).strip()
            
            tracks.append({
                "id": track.get_url_track, # Используем URL как ID
                "title": clean_title,
                "artist": track.get_author,
                "album": "Hitmo", # У парсера нет поля альбома
                "cover": track.get_picture_url,
                "query": track.direct_download_link, # ТУТ САМАЯ ВАЖНАЯ ЧАСТЬ - ПРЯМАЯ ССЫЛКА
                "duration_ms": track.get_duration * 1000 # Переводим в мс для совместимости
            })
        return tracks
    except Exception as e:
        print(f"Hitmo Parse Error: {e}")
        return []

# --- API ЭНДПОИНТЫ ---
@app.get("/api/search")
async def search_songs(q: str):
    # Запускаем парсинг в отдельном потоке, чтобы не блокировать сервер
    results = await run_in_threadpool(search_hitmo, q)
    return {"results": results}

@app.get("/api/stream")
async def stream_audio(url: str, request: Request):
    try:
        print(f"Streaming from Hitmo: {url}")
        
        # Получаем заголовок Range от клиента
        req_headers = {"Range": request.headers.get("range", "bytes=0-")}

        # Создаем клиент для стриминга
        client = httpx.AsyncClient(timeout=30.0)
        req = client.build_request("GET", url, headers=req_headers)
        resp = await client.send(req, stream=True)

        # Формируем правильные заголовки для аудио
        headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": "audio/mpeg", # Hitmo отдает MP3
            "Access-Control-Allow-Origin": "*"
        }
        if "content-range" in resp.headers:
            headers["Content-Range"] = resp.headers["content-range"]
        if "content-length" in resp.headers:
            headers["Content-Length"] = resp.headers["content-length"]

        # Генератор для передачи данных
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
