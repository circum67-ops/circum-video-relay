"""Serve only catalogued Telegram videos over HTTP Range requests.

Optimized for low-latency, YouTube-like streaming using:
  - 256 KB MTProto chunks for fast time-to-first-byte
  - In-memory LRU chunk cache (default 128 MB, configurable via CHUNK_CACHE_MAX)
  - Background read-ahead prefetching of upcoming chunks after each request
  - In-flight chunk deduplication for concurrent/overlapping Range requests
  - Periodic MTProto keep-alive to avoid cold reconnect stalls

Supports both local loopback mode (via start-video-relay.ps1) and Docker/cloud
hosting (Hugging Face Spaces, Railway, Render, Fly.io, VPS) using env vars:
  - TELEGRAM_API_ID, TELEGRAM_API_HASH, VIDEO_RELAY_KEY (required)
  - TELEGRAM_STRING_SESSION (optional; avoids mounting a .session file)
  - TELEGRAM_CATALOG_B64 (optional; base64-encoded telegram-catalog.json)
  - SESSION_PATH (default: work/telegram-session/bot)
  - CATALOG_PATH (default: work/telegram-catalog.json)
  - BIND_HOST (default: 127.0.0.1; set 0.0.0.0 in Docker)
  - PORT (default: 8799; HF Spaces uses 7860)
  - CHUNK_CACHE_MAX (default: 512 chunks * 256 KB = 128 MB)
  - PREFETCH_CHUNKS (default: 8 chunks = 2 MB read-ahead)
"""
import asyncio
import base64
import hashlib
import hmac
import json
import os
import pathlib
import re
import sys
import time
from collections import OrderedDict

_deps = pathlib.Path('work/telegram-deps')
if _deps.exists():
    sys.path.insert(0, str(_deps.resolve()))
from aiohttp import web
from telethon import TelegramClient, functions, types
from telethon.sessions import StringSession


MAX_RANGE_BYTES = 4 * 1024 * 1024  # Cap single HTTP response to 4 MB
CHUNK_SIZE = 262144  # 256 KB Telegram MTProto chunk for fast TTFB
MSG_CACHE_TTL = 1800  # 30 min message metadata cache
CHUNK_CACHE_MAX = max(32, int(os.environ.get('CHUNK_CACHE_MAX', '512')))  # 512 * 256 KB = 128 MB RAM
PREFETCH_CHUNKS = max(0, min(16, int(os.environ.get('PREFETCH_CHUNKS', '8'))))  # 2 MB read-ahead
KEEPALIVE_SECONDS = 60


def byte_range(value, size):
    if not value:
        return 0, min(size - 1, 1024 * 1024 - 1), size > 1024 * 1024
    match = re.fullmatch(r'bytes=(\d*)-(\d*)', value.strip())
    if not match or not any(match.groups()) or size <= 0:
        raise ValueError('Invalid range')
    first, last = match.groups()
    if not first:
        length = min(int(last), MAX_RANGE_BYTES)
        if length <= 0:
            raise ValueError('Invalid range')
        return max(0, size - length), size - 1, True
    start = int(first)
    if start >= size:
        raise ValueError('Invalid range')
    if last:
        end = min(int(last), size - 1, start + MAX_RANGE_BYTES - 1)
    else:
        default_chunk = 1024 * 1024 if start == 0 else 2 * 1024 * 1024
        end = min(size - 1, start + default_chunk - 1)
    if end < start:
        raise ValueError('Invalid range')
    return start, end, True


async def make_app():
    secret = os.environ['VIDEO_RELAY_KEY']
    if len(secret) < 32:
        raise RuntimeError('Relay key is too short')
    catalog = {}
    catalog_b64 = os.environ.get('TELEGRAM_CATALOG_B64', '').strip()
    catalog_path = pathlib.Path(os.environ.get('CATALOG_PATH', 'work/telegram-catalog.json'))
    if catalog_b64:
        raw_catalog = json.loads(base64.b64decode(catalog_b64).decode('utf8'))
    else:
        raw_catalog = json.loads(catalog_path.read_text(encoding='utf8'))
    for item in raw_catalog:
        match = re.fullmatch(r'https://t\.me/c/(\d+)/(\d+)', item['url'])
        if match:
            rid = hashlib.sha256(item['url'].encode()).hexdigest()[:32]
            catalog[rid] = (int(match[1]), int(match[2]), int(item['size']))

    string_session = os.environ.get('TELEGRAM_STRING_SESSION', '').strip()
    session_target = (
        StringSession(string_session)
        if string_session
        else os.environ.get('SESSION_PATH', 'work/telegram-session/bot')
    )
    client = TelegramClient(
        session_target,
        int(os.environ['TELEGRAM_API_ID']),
        os.environ['TELEGRAM_API_HASH'],
        flood_sleep_threshold=0,
        connection_retries=5,
        retry_delay=1,
    )
    await client.connect()
    if not await client.is_user_authorized():
        raise RuntimeError('Telegram session is not authorized')

    peers = {}
    for channel in {x[0] for x in catalog.values()}:
        result = await client(functions.channels.GetChannelsRequest([types.InputChannel(channel, 0)]))
        chat = next(c for c in result.chats if c.id == channel)
        peers[channel] = types.InputPeerChannel(channel, chat.access_hash)

    slots = asyncio.Semaphore(12)
    msg_cache = {}
    chunk_cache = OrderedDict()
    cached_bytes = 0
    inflight = {}  # key -> asyncio.Future[bytes]
    prefetch_tasks = {}  # (channel, mid) -> asyncio.Task
    started_at = time.monotonic()

    def cache_put(key, data):
        nonlocal cached_bytes
        if key in chunk_cache:
            cached_bytes -= len(chunk_cache[key])
            chunk_cache.move_to_end(key)
        chunk_cache[key] = data
        cached_bytes += len(data)
        while len(chunk_cache) > CHUNK_CACHE_MAX:
            _, evicted = chunk_cache.popitem(last=False)
            cached_bytes -= len(evicted)

    async def ensure_connected():
        if not client.is_connected():
            await client.connect()

    async def get_cached_message(channel, mid, size):
        now = time.monotonic()
        cached = msg_cache.get((channel, mid))
        if cached and now - cached[1] < MSG_CACHE_TTL:
            return cached[0]
        await ensure_connected()
        message = await client.get_messages(peers[channel], ids=mid)
        if not message or not message.document or message.document.size != size:
            raise web.HTTPNotFound()
        msg_cache[(channel, mid)] = (message, now)
        if len(msg_cache) > 512:
            oldest = min(msg_cache, key=lambda k: msg_cache[k][1])
            msg_cache.pop(oldest, None)
        return message

    async def fetch_chunks(message, channel, mid, size, start_offset, count):
        """Download up to `count` sequential 256 KB chunks into cache."""
        if count <= 0 or start_offset >= size:
            return
        await ensure_connected()
        pos = start_offset
        fetched = 0
        limit_bytes = min(size - start_offset, count * CHUNK_SIZE)
        stream = client.iter_download(
            message.media,
            offset=start_offset,
            request_size=CHUNK_SIZE,
            chunk_size=CHUNK_SIZE,
            file_size=size,
            limit=count,
        )
        async with stream:
            async for chunk in stream:
                data = bytes(chunk)
                cache_put((channel, mid, pos), data)
                fut = inflight.pop((channel, mid, pos), None)
                if fut and not fut.done():
                    fut.set_result(data)
                pos += len(data)
                fetched += 1
                if pos >= start_offset + limit_bytes or fetched >= count:
                    break

    def schedule_prefetch(message, channel, mid, size, next_pos):
        if PREFETCH_CHUNKS <= 0 or next_pos >= size:
            return
        aligned = next_pos // CHUNK_SIZE * CHUNK_SIZE
        # Skip if the next chunk is already cached
        if (channel, mid, aligned) in chunk_cache:
            # Find first uncached offset within prefetch window
            found = None
            for i in range(1, PREFETCH_CHUNKS):
                cand = aligned + i * CHUNK_SIZE
                if cand >= size:
                    return
                if (channel, mid, cand) not in chunk_cache:
                    found = cand
                    break
            if found is None:
                return
            aligned = found
        tkey = (channel, mid)
        existing = prefetch_tasks.get(tkey)
        if existing and not existing.done():
            return

        async def _run():
            try:
                remaining = 0
                for i in range(PREFETCH_CHUNKS):
                    cand = aligned + i * CHUNK_SIZE
                    if cand >= size:
                        break
                    if (channel, mid, cand) not in chunk_cache:
                        remaining = i + 1
                if remaining > 0:
                    await fetch_chunks(message, channel, mid, size, aligned, remaining)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            finally:
                if prefetch_tasks.get(tkey) is task:
                    prefetch_tasks.pop(tkey, None)

        task = asyncio.create_task(_run())
        prefetch_tasks[tkey] = task

    async def keepalive_loop():
        while True:
            await asyncio.sleep(KEEPALIVE_SECONDS)
            try:
                await ensure_connected()
            except asyncio.CancelledError:
                raise
            except Exception:
                pass

    keepalive_task = asyncio.create_task(keepalive_loop())

    async def video(request):
        if not hmac.compare_digest(request.headers.get('X-CirCum-Relay', ''), secret):
            raise web.HTTPForbidden()
        rid = request.match_info['rid']
        item = catalog.get(rid)
        if not item:
            raise web.HTTPNotFound()
        channel, mid, size = item
        try:
            start, end, partial = byte_range(request.headers.get('Range'), size)
        except ValueError:
            return web.Response(status=416, headers={'Content-Range': f'bytes */{size}'})
        etag = f'"{rid}-{size}"'
        headers = {
            'Accept-Ranges': 'bytes',
            'Content-Type': 'video/mp4',
            'Content-Length': str(end - start + 1),
            'Cache-Control': 'private, max-age=3600',
            'ETag': etag,
        }
        if partial:
            headers['Content-Range'] = f'bytes {start}-{end}/{size}'
        status = 206 if partial else 200
        if request.method == 'HEAD':
            return web.Response(status=status, headers=headers)

        async with slots:
            response = None
            try:
                message = await get_cached_message(channel, mid, size)
                mime = message.document.mime_type or ''
                if mime.startswith('video/'):
                    headers['Content-Type'] = mime
                response = web.StreamResponse(status=status, headers=headers)

                aligned = start // CHUNK_SIZE * CHUNK_SIZE
                position = aligned
                while position <= end:
                    key = (channel, mid, position)
                    if key in chunk_cache:
                        chunk_cache.move_to_end(key)
                        data = chunk_cache[key]
                        left = max(0, start - position)
                        right = min(len(data), end + 1 - position)
                        if not response.prepared:
                            await response.prepare(request)
                        if right > left:
                            await response.write(data[left:right])
                        position += len(data)
                        continue

                    if key in inflight:
                        data = await asyncio.shield(inflight[key])
                        left = max(0, start - position)
                        right = min(len(data), end + 1 - position)
                        if not response.prepared:
                            await response.prepare(request)
                        if right > left:
                            await response.write(data[left:right])
                        position += len(data)
                        continue

                    # Download directly from Telegram from `position` through `end`
                    await ensure_connected()
                    chunks_needed = ((end - position) // CHUNK_SIZE) + 1
                    stream = client.iter_download(
                        message.media,
                        offset=position,
                        request_size=CHUNK_SIZE,
                        chunk_size=CHUNK_SIZE,
                        file_size=size,
                        limit=chunks_needed,
                    )
                    async with stream:
                        async for chunk in stream:
                            data = bytes(chunk)
                            ckey = (channel, mid, position)
                            cache_put(ckey, data)
                            fut = inflight.pop(ckey, None)
                            if fut and not fut.done():
                                fut.set_result(data)
                            left = max(0, start - position)
                            right = min(len(data), end + 1 - position)
                            if not response.prepared:
                                await response.prepare(request)
                            if right > left:
                                await response.write(data[left:right])
                            position += len(data)
                            if position > end:
                                break

                if response.prepared:
                    await response.write_eof()

                # Warm the cache ahead of the browser's next sequential Range request
                schedule_prefetch(message, channel, mid, size, position)
                return response
            except (ConnectionResetError, asyncio.CancelledError):
                raise
            except web.HTTPException:
                raise
            except Exception as exc:
                msg_cache.pop((channel, mid), None)
                print('Video stream failed:', type(exc).__name__, flush=True)
                if response is not None and response.prepared:
                    return response
                raise web.HTTPServiceUnavailable() from exc

    async def health(_request):
        return web.json_response({
            'ok': True,
            'catalog': len(catalog),
            'connected': client.is_connected(),
            'cached_chunks': len(chunk_cache),
            'cached_mb': round(cached_bytes / (1024 * 1024), 2),
            'prefetch_active': len(prefetch_tasks),
            'uptime_s': int(time.monotonic() - started_at),
        })

    app = web.Application(client_max_size=1024)
    app.router.add_get('/', health)
    app.router.add_get('/health', health)
    app.router.add_get('/video/{rid:[0-9a-f]{32}}', video)
    app.router.add_head('/video/{rid:[0-9a-f]{32}}', video)

    async def cleanup(_):
        keepalive_task.cancel()
        for task in list(prefetch_tasks.values()):
            task.cancel()
        await client.disconnect()

    app.on_cleanup.append(cleanup)
    return app


if __name__ == '__main__':
    host = os.environ.get('BIND_HOST', '127.0.0.1')
    port = int(os.environ.get('PORT', '8799'))
    web.run_app(make_app(), host=host, port=port, access_log=None)
