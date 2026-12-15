import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/search")
async def search_songs(q: str, type: str = "song"):
    entity = "song"
    if type == "album":
        entity = "album"
    elif type == "artist":
        entity = "musicArtist"

    url = f"https://itunes.apple.com/search?term={q}&entity={entity}&media=music&limit=30&country=US"

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            response = await client.get(url)
            data = response.json()

            results = []
            for item in data.get("results", []):
                if "artworkUrl100" not in item:
                    continue

                cover = item["artworkUrl100"].replace("100x100bb", "600x600bb")

                if type == "song":
                    preview = item.get("previewUrl")
                    if not preview:
                        continue
                    results.append({
                        "id": item["trackId"],
                        "title": item["trackName"],
                        "artist": item["artistName"],
                        "album": item.get("collectionName", "Single"),
                        "cover": cover,
                        "url": preview,
                        "query": preview,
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
        async with httpx.AsyncClient(timeout=15.0) as client:
            response = await client.get(url)
            data = response.json()

            tracks = []
            for item in data.get("results", [])[1:]:
                preview = item.get("previewUrl")
                if not preview:
                    continue
                tracks.append({
                    "id": item["trackId"],
                    "title": item["trackName"],
                    "artist": item["artistName"],
                    "album": item.get("collectionName", "Album"),
                    "cover": item["artworkUrl100"].replace("100x100bb", "600x600bb"),
                    "url": preview,
                    "trackNumber": item.get("trackNumber", 0)
                })
            return {"tracks": tracks}
    except Exception as e:
        print(f"Album Tracks Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/stream")
async def stream_audio(url: str, request: Request):
    try:
        print(f"Streaming: {url}")
        range_header = request.headers.get("range", "bytes=0-")

        client = httpx.AsyncClient(timeout=20.0)
        req = client.build_request("GET", url, headers={"Range": range_header})
        resp = await client.send(req, stream=True)

        content_type = resp.headers.get("content-type", "audio/mp4")
        headers = {
            "Accept-Ranges": "bytes",
            "Content-Type": content_type,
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
