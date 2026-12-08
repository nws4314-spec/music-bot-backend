import yt_dlp
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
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
    # Map our frontend types to iTunes entity types
    entity = "song"
    if type == "album": entity = "album"
    elif type == "artist": entity = "musicArtist"

    # iTunes API call
    url = f"https://itunes.apple.com/search?term={q}&entity={entity}&media=music&limit=30&country=US"
    
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(url)
            data = response.json()
            
            results = []
            for item in data.get("results", []):
                # Skip items without cover art
                if "artworkUrl100" not in item: continue
                
                # Get high-res cover
                cover = item["artworkUrl100"].replace("100x100bb", "600x600bb")
                
                if type == "song":
                    if "previewUrl" not in item: continue # Skip if no audio exists in iTunes
                    results.append({
                        "id": item["trackId"],
                        "title": item["trackName"],
                        "artist": item["artistName"],
                        "album": item["collectionName"],
                        "cover": cover,
                        "query": f'{item["artistName"]} - {item["trackName"]} audio', # Query for yt-dlp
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
            # First item is album info, skip it (slice 1)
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
async def stream_audio(q: str, duration: int = 0):
    try:
        # Create cache key based on query
        cache_key = q.lower().replace(" ", "_")
        now = time.time()

        if cache_key in url_cache and url_cache[cache_key]['expires'] > now:
            print(f"Cache hit: {cache_key}")
            return RedirectResponse(url=url_cache[cache_key]['url'])

        # Use yt-dlp to find the audio stream based on the strict iTunes query
        ydl_opts = {
            'format': 'bestaudio/best', 
            'quiet': True, 
            'noplaylist': True, 
            'nocheckcertificate': True,
            'default_search': 'ytsearch1' # Get only the top 1 result
        }
        
        print(f"Streaming: {q}")
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            # We search strictly for "Artist - Title audio"
            info = ydl.extract_info(q, download=False)
            
            if 'entries' in info and len(info['entries']) > 0:
                video_info = info['entries'][0]
            else:
                video_info = info

            # Extract direct audio URL
            if 'url' in video_info:
                audio_url = video_info['url']
            else:
                formats = video_info.get('formats', [])
                audio_formats = [f for f in formats if f.get('acodec') != 'none' and f.get('vcodec') == 'none']
                if audio_formats:
                    audio_url = audio_formats[-1]['url']
                else:
                    audio_url = formats[-1]['url']
            
            url_cache[cache_key] = {'url': audio_url, 'expires': now + 3600}
            return RedirectResponse(url=audio_url)

    except Exception as e:
        print(f"Stream Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)