import yt_dlp
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
import time

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

url_cache = {}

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
async def stream_audio(q: str):
    try:
        # Force m4a format for Apple/Android compatibility
        ydl_opts = {
            'format': 'bestaudio[ext=m4a]/bestaudio', 
            'quiet': True, 
            'noplaylist': True, 
            'nocheckcertificate': True,
            'default_search': 'ytsearch1' 
        }
        
        print(f"Streaming: {q}")
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(q, download=False)
            
            if 'entries' in info and len(info['entries']) > 0:
                video_info = info['entries'][0]
            else:
                video_info = info

            audio_url = video_info['url'] if 'url' in video_info else video_info['formats'][-1]['url']
            
            # Proxy stream to avoid Telegram blocking direct YouTube links
            async def stream_generator():
                async with httpx.AsyncClient() as client:
                    headers = {
                        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                        'Range': 'bytes=0-'
                    }
                    async with client.stream("GET", audio_url, headers=headers) as response:
                        async for chunk in response.aiter_bytes():
                            yield chunk

            return StreamingResponse(stream_generator(), media_type="audio/mp4")

    except Exception as e:
        print(f"Stream Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
