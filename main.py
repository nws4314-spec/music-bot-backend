import yt_dlp
import httpx
from fastapi import FastAPI, HTTPException, Response
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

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
        # Using player_client ios/android bypasses some YouTube bot blocks
        ydl_opts = {
            'format': 'bestaudio[ext=m4a]/bestaudio', 
            'quiet': True, 
            'noplaylist': True, 
            'nocheckcertificate': True,
            'default_search': 'ytsearch1',
            'extractor_args': {
                'youtube': {
                    'player_client': ['ios', 'android']
                }
            }
        }
        
        print(f"Streaming request for: {q}")
        
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(q, download=False)
            
            if 'entries' in info and len(info['entries']) > 0:
                video_info = info['entries'][0]
            else:
                video_info = info

            audio_url = video_info['url'] if 'url' in video_info else video_info['formats'][-1]['url']
            
            # Get headers from the direct YouTube URL to pass to the client
            async with httpx.AsyncClient() as client:
                head_req = await client.head(audio_url)
                content_length = head_req.headers.get('content-length')
                content_type = head_req.headers.get('content-type', 'audio/mp4')

            async def stream_generator():
                async with httpx.AsyncClient() as client:
                    async with client.stream("GET", audio_url) as response:
                        async for chunk in response.aiter_bytes():
                            yield chunk

            headers = {
                "Accept-Ranges": "bytes",
                "Content-Type": content_type,
            }
            if content_length:
                headers["Content-Length"] = content_length

            return StreamingResponse(stream_generator(), headers=headers)

    except Exception as e:
        print(f"Stream Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/ping")
def ping():
    return {"status": "alive"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
