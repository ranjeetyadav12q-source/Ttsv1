import asyncio
import inspect
import socket
import aiohttp
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
import edge_tts

app = FastAPI()

_SIG = set(inspect.signature(edge_tts.Communicate.__init__).parameters.keys())
_HAS_CONN = "connector" in _SIG
_HAS_CT = "connect_timeout" in _SIG
_HAS_RT = "receive_timeout" in _SIG


async def _synthesize(text: str, voice: str, rate: str, pitch: str) -> bytes:
    kwargs = {"rate": rate, "pitch": pitch}
    if _HAS_CT:
        kwargs["connect_timeout"] = 15
    if _HAS_RT:
        kwargs["receive_timeout"] = 45

    conn = aiohttp.TCPConnector(family=socket.AF_INET) if _HAS_CONN else None
    if conn is not None:
        kwargs["connector"] = conn

    stream = edge_tts.Communicate(text, voice, **kwargs).stream().__aiter__()
    buf = bytearray()
    try:
        while True:
            try:
                chunk = await asyncio.wait_for(stream.__anext__(), timeout=40)
            except StopAsyncIteration:
                break
            if chunk["type"] == "audio":
                buf.extend(chunk["data"])
        return bytes(buf)
    finally:
        try:
            await asyncio.wait_for(stream.aclose(), timeout=5.0)
        except Exception:
            pass
        if conn is not None and not conn.closed:
            try:
                await conn.close()
            except Exception:
                pass


@app.get("/")
async def health():
    return {"status": "ok", "service": "python-tts-worker"}


@app.post("/")
async def generate_tts(request: Request):
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON"}, status_code=400)

    text = str(body.get("text", "")).strip()
    voice = str(body.get("voice", "hi-IN-MadhurNeural"))
    rate = str(body.get("rate", "+0%"))
    pitch = str(body.get("pitch", "+0Hz"))

    if not text:
        return JSONResponse({"error": "Empty text"}, status_code=400)

    try:
        audio = await asyncio.wait_for(_synthesize(text, voice, rate, pitch), timeout=90)
        if len(audio) <= 100:
            return JSONResponse({"error": "EmptyAudio"}, status_code=503)
        return Response(content=audio, media_type="audio/mpeg")
    except asyncio.TimeoutError:
        return JSONResponse({"error": "Timeout"}, status_code=503)
    except Exception as err:
        return JSONResponse({"error": str(err)[:180]}, status_code=503)
