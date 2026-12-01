import os
import json
import asyncio
import urllib.parse
import urllib.request
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import PlainTextResponse, StreamingResponse
from telethon import TelegramClient, events
import uvicorn

API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
CHANNEL_ID = int(os.environ.get("CHANNEL_ID", "0"))
HOST = os.environ.get("RENDER_EXTERNAL_HOSTNAME", "localhost:10000")
PORT = int(os.environ.get("PORT", "10000"))

FIREBASE_SYNC_URL = "https://my-movie-80-default-rtdb.firebaseio.com/telegram_storage.json"

client = TelegramClient("bot_session", API_ID, API_HASH)
app = FastAPI()
MSG_CACHE = {}


def format_size(size_bytes: int) -> str:
    if not size_bytes:
        return ""
    mb = size_bytes / (1024 * 1024)
    if mb >= 1024:
        return f"{mb / 1024:.2f} GB"
    return f"{mb:.1f} MB"


def push_to_firebase(title: str, stream_url: str, size_str: str):
    payload = json.dumps({
        "title": title,
        "streamUrl": stream_url,
        "downloadUrl": stream_url,
        "size": size_str
    }).encode("utf-8")

    req = urllib.request.Request(
        FIREBASE_SYNC_URL,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status


@client.on(events.NewMessage(pattern="/start"))
async def start_handler(event):
    await event.reply(
        "🎬 **CineBox File-to-Link Bot Ready!**\n\n"
        "Kisi bhi movie file ko yahan forward karein—link ban kar seedha aapke **CineBox Admin Panel** mein sync ho jayega."
    )


@client.on(events.NewMessage)
async def file_handler(event):
    if not event.file or (event.text and event.text.startswith("/start")):
        return

    wait_msg = await event.reply("⏳ STORAGE channel mein upload aur Admin Panel se sync ho raha hai...")
    try:
        sent = await client.send_file(
            CHANNEL_ID,
            event.message.media,
            caption=event.message.text or ""
        )
        raw_name = event.file.name or "movie.mp4"
        safe_name = urllib.parse.quote(raw_name)
        direct_url = f"https://{HOST}/dl/{sent.id}/{safe_name}"
        size_str = format_size(event.file.size or 0)

        sync_status = "✅ **Admin Panel mein Sync ho gaya!**"
        try:
            await asyncio.to_thread(push_to_firebase, raw_name, direct_url, size_str)
        except Exception as fb_err:
            sync_status = f"⚠️ Link ban gaya par Firebase Sync ruka: `{fb_err}`"

        await wait_msg.edit(
            f"✅ **Direct Link Ready!**\n"
            f"{sync_status}\n\n"
            f"`{direct_url}`"
        )
    except Exception as e:
        await wait_msg.edit(f"❌ Error: {e}")


@app.on_event("startup")
async def startup_event():
    await client.start(bot_token=BOT_TOKEN)
    asyncio.create_task(client.run_until_disconnected())


@app.get("/")
async def health_check():
    return PlainTextResponse("CineBox File-to-Link Server is Running!")


@app.get("/dl/{msg_id}/{filename}")
@app.get("/dl/{msg_id}")
async def stream_file(msg_id: int, request: Request, filename: str = "video.mp4"):
    msg = MSG_CACHE.get(msg_id)
    if not msg:
        msg = await client.get_messages(CHANNEL_ID, ids=msg_id)
        if not msg or not msg.file:
            raise HTTPException(status_code=404, detail="File not found")
        if len(MSG_CACHE) > 200:
            MSG_CACHE.clear()
        MSG_CACHE[msg_id] = msg

    file_size = msg.file.size
    mime_type = msg.file.mime_type or "video/mp4"
    real_name = msg.file.name or filename

    range_header = request.headers.get("range")
    start = 0
    end = file_size - 1
    status_code = 200

    if range_header and range_header.startswith("bytes="):
        parts = range_header.replace("bytes=", "").split("-")
        if parts[0]:
            start = int(parts[0])
        if len(parts) > 1 and parts[1]:
            end = int(parts[1])
        status_code = 206

    total_to_send = end - start + 1
    headers = {
        "Content-Type": mime_type,
        "Content-Length": str(total_to_send),
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=3600",
        "Content-Disposition": f'inline; filename="{real_name}"',
    }
    if status_code == 206:
        headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

    async def file_iterator():
        aligned_offset = (start // 4096) * 4096
        skip_bytes = start - aligned_offset
        bytes_sent = 0
        async for chunk in client.iter_download(
            msg.media, offset=aligned_offset, chunk_size=256 * 1024
        ):
            if skip_bytes > 0:
                if len(chunk) <= skip_bytes:
                    skip_bytes -= len(chunk)
                    continue
                chunk = chunk[skip_bytes:]
                skip_bytes = 0
            remaining = total_to_send - bytes_sent
            if len(chunk) > remaining:
                chunk = chunk[:remaining]
            yield chunk
            bytes_sent += len(chunk)
            if bytes_sent >= total_to_send:
                break

    return StreamingResponse(file_iterator(), status_code=status_code, headers=headers)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
