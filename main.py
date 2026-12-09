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

# Cache for URLs to speed up playback of the same tracks
url_cache = {}

def extract_audio_url(q):
    if q in url_cache:
        print(f"Cache hit for: {q}")
        return url_cache[q]

    ydl_opts = {
        'format': 'bestaudio[ext=m4a]/bestaudio', 
        'quiet': True, 
        'noplaylist': True, 
        'nocheckcertificate': True,
        'default_search': 'ytsearch1',
        'socket_timeout': 30,
        'retries': 3,
        'source_address': '0.0.0.0', # <--- Принудительно используем IPv4 для Zapret
        'extractor_args': {
            'youtube': {
                'player_client': ['ios', 'android', 'web_creator']
            }
        }
    }
    
    print(f"Extracting URL for: {q}")
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(q, download=False)
        video_info = info['entries'][0] if 'entries' in info and len(info['entries']) > 0 else info
        audio_url = video_info['url']
        
        url_cache[q] = audio_url
        return audio_url

@app.get("/api/search")
async def search_songs(q: str, type: str = "song"):
    entity = "song"
    if type == "album": entity = "album"
    elif type == "artist": entity = "musicArtist"

    url = f"https://itunes.apple.com/search?term={q}&entity={entity}&media=music&limit=30&country=US"
    
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(url)
            data = response.json()
            
            results = []
            for item in data.get("results", []):
                if "artworkUrl100" not in item: continue
                
                cover = item["artworkUrl100"].replace("100x100bb", "600x600bb")
                
                if type == "song":
                    if "previewUrl" not in item: continue
                    results.append({
                        "id": item["trackId"],
                        "title": item["trackName"],
                        "artist": item["artistName"],
                        "album": item["collectionName"],
                        "cover": cover,
                        "query": f'{item["artistName"]} - {item["trackName"]} audio',
                        "duration_ms": item.get("trackTimeMillis", 0)
                    })
                elif type == "album":
                    results.append({
                        "id": item["collectionId"],
                        "title": item["collectionName"],
                        "artist": item["artistName"],
                        "cover": cover,
                        "trackCount": item.get("trackCount", 0)
                    })
                elif type == "artist":
                    results.append({
                        "id": item["artistId"],
                        "title": item["artistName"],
                        "artist": "Artist",
                        "cover": "https://ui-avatars.com/api/?name=" + item["artistName"].replace(" ", "+") + "&background=random&color=fff&size=300"
                    })
            
            return {"results": results}
            
    except Exception as e:
        print(f"Search Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/album_tracks")
async def get_album_tracks(collection_id: int):
    url = f"https://itunes.apple.com/lookup?id={collection_id}&entity=song&country=US"
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(url)
            data = response.json()
            
            tracks = []
            for item in data.get("results", [])[1:]:
                if "previewUrl" not in item: continue
                tracks.append({
                    "id": item["trackId"],
                    "title": item["trackName"],
                    "artist": item["artistName"],
                    "album": item["collectionName"],
                    "cover": item["artworkUrl100"].replace("100x100bb", "600x600bb"),
                    "query": f'{item["artistName"]} - {item["trackName"]} audio',
                    "trackNumber": item.get("trackNumber", 0)
                })
            return {"tracks": tracks}
    except Exception as e:
        print(f"Album Tracks Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/stream")
async def stream_audio(q: str, request: Request):
    try:
        print(f"Streaming request: {q}")
        
        audio_url = await run_in_threadpool(extract_audio_url, q)

        req_headers = {"Range": request.headers.get("range", "bytes=0-")}

        client = httpx.AsyncClient()
        req = client.build_request("GET", audio_url, headers=req_headers)
        resp = await client.send(req, stream=True)

        headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": "audio/mp4",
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
