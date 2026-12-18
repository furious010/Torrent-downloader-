import os, time, asyncio, shutil, uuid, base64
import aiohttp
import libtorrent as lt
from aiohttp import web
from pyrogram import Client, filters

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]          # SAME token on all services
OWNER_ID = int(os.environ["OWNER_ID"])
SECRET = os.environ["SECRET"]                # same random string on all services
COORD = os.environ.get("COORDINATOR") == "1" # only ONE service sets this to 1
WORKER_URLS = [u.strip().rstrip("/") for u in
               os.environ.get("WORKER_URLS", "").split(",") if u.strip()]
PORT = int(os.environ.get("PORT", 10000))
LIMIT = 2000 * 1024 * 1024

app = Client("w", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN,
             in_memory=True, no_updates=not COORD)
PUBLIC = os.environ.get("PUBLIC") == "1"   # 1 = sab use kar sakte hain
ALLOWED = {OWNER_ID} | {int(x) for x in os.environ.get("ALLOWED_USERS", "").split(",") if x.strip()}
COOLDOWN = int(os.environ.get("COOLDOWN_MIN", 15)) * 60
last_use = {}


async def _allowed(_, __, m):
    return bool(m.from_user) and (PUBLIC or m.from_user.id in ALLOWED)

owner = filters.create(_allowed)
ses = lt.session({"listen_interfaces": "0.0.0.0:6881", "enable_dht": True})
busy = asyncio.Lock()


# ---------------- worker side: download one part ----------------
async def fetch_part(source, folder, status, idx, total_parts):
    if source.startswith("magnet:"):
        p = lt.parse_magnet_uri(source)
    else:
        p = lt.add_torrent_params()
        p.ti = lt.torrent_info(source)
    p.save_path = folder
    h = ses.add_torrent(p)
    try:
        for _ in range(60):
            if h.status().has_metadata:
                break
            await asyncio.sleep(5)
        else:
            raise RuntimeError("Metadata nahi mila (seeders kam?)")

        ti = h.torrent_file()
        fs = ti.files()
        f = max(range(fs.num_files()), key=lambda i: fs.file_size(i))
        size, off, plen = fs.file_size(f), fs.file_offset(f), ti.piece_length()
        start, end = size * (idx - 1) // total_parts, size * idx // total_parts
        first, last = (off + start) // plen, (off + end - 1) // plen
        if end - start > LIMIT:
            raise RuntimeError("Part 2GB se bada hai, aur workers lagao")

        h.prioritize_pieces([0] * ti.num_pieces())
        for i in range(first, last + 1):
            h.piece_priority(i, 4)

        total, tick = last - first + 1, 0
        while True:
            done = sum(1 for i in range(first, last + 1) if h.have_piece(i))
            if done == total:
                break
            tick += 1
            if tick % 3 == 0:
                s = h.status()
                await status.edit_text(
                    f"⏳ Part {idx}/{total_parts}: {done*100//total}% "
                    f"({s.download_rate//1024} KB/s, {s.num_peers} peers)")
            await asyncio.sleep(5)

        src = os.path.join(folder, fs.file_path(f))
        out = os.path.join(folder, f"{os.path.basename(src)}.part{idx}of{total_parts}")
        with open(src, "rb") as a, open(out, "wb") as b:
            a.seek(start)
            left = end - start
            while left > 0:
                buf = a.read(min(8 * 1024 * 1024, left))
                if not buf:
                    break
                b.write(buf)
                left -= len(buf)
        return out
    finally:
        ses.remove_torrent(h)


async def run_part(chat_id, source, idx, total_parts):
    folder = f"/tmp/dl_{uuid.uuid4().hex[:8]}"
    os.makedirs(folder, exist_ok=True)
    status = await app.send_message(chat_id, f"🔎 Part {idx}/{total_parts}: shuru...")
    async with busy:
        try:
            part = await fetch_part(source, folder, status, idx, total_parts)
            await status.edit_text(f"📤 Part {idx}/{total_parts} upload ho raha hai...")
            await app.send_document(chat_id, part)
            await status.edit_text(f"✅ Part {idx}/{total_parts} done")
        except Exception as e:
            await status.edit_text(f"❌ Part {idx}/{total_parts}: {e}")
        finally:
            shutil.rmtree(folder, ignore_errors=True)
            if source.endswith(".torrent") and os.path.exists(source):
                os.remove(source)


async def job(request):
    if request.headers.get("X-Secret") != SECRET:
        return web.Response(status=403)
    d = await request.json()
    if d.get("magnet"):
        source = d["magnet"]
    else:
        source = f"/tmp/{uuid.uuid4().hex}.torrent"
        with open(source, "wb") as f:
            f.write(base64.b64decode(d["torrent_b64"]))
    asyncio.create_task(run_part(d["chat_id"], source, d["idx"], d["total"]))
    return web.Response(status=202, text="accepted")


# ---------------- coordinator side: split work ----------------
async def send_job(session, url, payload):
    for _ in range(4):  # retries, because sleeping services take time to wake
        try:
            async with session.post(url + "/job", json=payload,
                                    headers={"X-Secret": SECRET},
                                    timeout=aiohttp.ClientTimeout(total=100)) as r:
                if r.status == 202:
                    return True
        except Exception:
            await asyncio.sleep(5)
    return False


async def dispatch(m, magnet=None, torrent_b64=None):
    uid = m.from_user.id
    if uid != OWNER_ID:
        wait = COOLDOWN - (time.time() - last_use.get(uid, 0))
        if wait > 0:
            return await m.reply_text(f"⏳ {int(wait // 60) + 1} minute baad dobara try karo.")
        last_use[uid] = time.time()
    n = len(WORKER_URLS)
    note = await m.reply_text(f"📨 {n} workers ko kaam de raha hoon...")
    async with aiohttp.ClientSession() as s:
        res = await asyncio.gather(*[
            send_job(s, u, {"chat_id": m.chat.id, "magnet": magnet,
                            "torrent_b64": torrent_b64, "idx": i + 1, "total": n})
            for i, u in enumerate(WORKER_URLS)])
    bad = [i + 1 for i, ok in enumerate(res) if not ok]
    await note.edit_text("✅ Sab workers shuru ho gaye" if not bad
                         else f"⚠️ Ye workers jawab nahi de rahe: {bad}")


@app.on_message(filters.command("start") & owner)
async def start(_, m):
    await m.reply_text("Magnet link ya .torrent file bhejo. File 4 parts mein aayegi.\nJodne ke liye: Linux/Mac: cat file.part* > file | Windows: copy /b part1+part2+part3+part4 file")


@app.on_message(filters.text & owner & ~filters.command("start"))
async def on_text(_, m):
    if m.text.strip().startswith("magnet:"):
        await dispatch(m, magnet=m.text.strip())


@app.on_message(filters.document & owner)
async def on_file(c, m):
    if (m.document.file_name or "").endswith(".torrent"):
        path = await m.download(f"/tmp/{uuid.uuid4().hex}.torrent")
        with open(path, "rb") as f:
            data = base64.b64encode(f.read()).decode()
        os.remove(path)
        await dispatch(m, torrent_b64=data)


async def main():
    web_app = web.Application()
    web_app.router.add_get("/", lambda _: web.Response(text="ok"))
    web_app.router.add_post("/job", job)
    r = web.AppRunner(web_app)
    await r.setup()
    await web.TCPSite(r, "0.0.0.0", PORT).start()
    await app.start()
    await asyncio.Event().wait()

asyncio.get_event_loop().run_until_complete(main())
