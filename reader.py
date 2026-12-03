"""
Verimed recalls reader — reads the recall channels with the reader Telegram account
and sends new messages to the Verimed Apps Script (Recalls.gs).
Runs on GitHub Actions: one run stays alive ~6 hours. It asks the site to correct every 5 minutes,
but pulls the channels only every PULL_EVERY_MIN (from the site, default 60) — or right away when
the admin presses «اسحب من القنوات الحين». Secrets needed:
  TG_API_ID, TG_API_HASH, TG_SESSION, APPS_SCRIPT_URL, RECALLS_SECRET
Channels: one per line in channels.txt (@username, t.me link, or numeric id)
"""
import asyncio, base64, io, json, os, sys, time, datetime as dt
try: sys.stdout.reconfigure(line_buffering=True)   # السجل في GitHub يطلع أول بأول (بدل ما ينطبع كله في آخر التشغيلة)
except Exception: pass
import requests
from telethon import TelegramClient
from telethon.sessions import StringSession
from PIL import Image

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
import re
SESSION = re.sub(r"[\s\"'`]", "", os.environ["TG_SESSION"])   # نشيل أي مسافة أو سطر أو علامة تنصيص دخلت وقت النسخ
print("TG_SESSION length:", len(SESSION), "(لازم يكون تقريباً 353–369)")
URL = os.environ["APPS_SCRIPT_URL"]
SECRET = os.environ["RECALLS_SECRET"]
MAX_PER_CHANNEL = int(os.environ.get("MAX_PER_CHANNEL", "300"))


START = time.time()
LOOP_MIN = int(os.environ.get("LOOP_MIN", "340"))   # 🔁 يظل شغال قرابة 6 ساعات ويسحب كل EVERY_MIN دقايق (GitHub يأخر الجدولة كثير)
EVERY_MIN = int(os.environ.get("EVERY_MIN", "5"))
LIMIT = 11 * 60


def call(action, payload, tries=5):
    payload = dict(payload, secret=SECRET)
    # التصحيح ياخذ لين 4.5 دقايق في الموقع، فلازم ننتظر أطول من كذا
    wait = 330 if action == "recallProcess" else 180
    for attempt in range(tries):                      # لو الموقع مشغول نعيد بعد شوي
        try:
            r = requests.post(URL, json={"action": action, "payload": payload}, timeout=wait)
            r.raise_for_status()
            j = r.json()
            if j.get("ok"):
                return j.get("data") or {}
            if j.get("code") != "BUSY":
                raise RuntimeError(f"{action}: {j.get('error')}")
        except (requests.RequestException, ValueError) as e:
            print("retry", action, e)
        time.sleep(15 * (attempt + 1))
    raise RuntimeError(f"{action}: busy after retries")


def jpeg_b64(raw):
    im = Image.open(io.BytesIO(raw)).convert("RGB")
    im.thumbnail((1600, 1600))
    buf = io.BytesIO()
    im.save(buf, "JPEG", quality=80)
    return base64.b64encode(buf.getvalue()).decode()


def channels():
    out = []
    raw = os.environ.get("CHANNELS", "").replace(",", "\n").splitlines()
    if not any(x.strip() for x in raw) and os.path.exists("channels.txt"):
        raw = open("channels.txt", encoding="utf-8").read().splitlines()
    for line in raw:
        line = line.split("#")[0].strip()
        if not line:
            continue
        if "t.me/" in line and "/+" not in line and "joinchat" not in line:
            line = "@" + line.rstrip("/").split("t.me/")[-1].split("/")[0]
        out.append(int(line) if line.lstrip("-").isdigit() else line)
    return out


async def pull(client, ents, state=None):
    state = state or call("recallState", {})
    last = state.get("last", {})
    since = dt.datetime.fromisoformat(state.get("since", "2026-12-01")).replace(tzinfo=dt.timezone(dt.timedelta(hours=3)))
    if True:
        for chan_no, ch in enumerate(channels(), 1):
            try:
                ent = ents.get(ch) or await client.get_entity(ch)
                ents[ch] = ent
            except Exception as e:
                print("!! cannot open a channel:", type(e).__name__); continue
            chat_id = str(ent.id)
            title = getattr(ent, "title", None) or getattr(ent, "username", "") or chat_id
            uname = getattr(ent, "username", None) or ""   # عشان رابط الرسالة (للمصدر في ملف اليوم)
            min_id = int(last.get(chat_id, 0))
            groups, order = {}, []
            n = 0
            async for m in client.iter_messages(ent, reverse=True, min_id=min_id,
                                                offset_date=None if min_id else since):
                if m.date < since:
                    continue
                n += 1
                if n > MAX_PER_CHANNEL:
                    break
                key = f"g{m.grouped_id}" if m.grouped_id else f"m{m.id}"
                if key not in groups:
                    groups[key] = {"chat_id": chat_id, "channel": title, "username": uname, "msg_id": m.id,
                                   "date": m.date.isoformat(), "text": "", "images": [], "_ids": []}
                    order.append(key)
                g = groups[key]
                g["_ids"].append(m.id)
                g["msg_id"] = max(g["msg_id"], m.id)
                if m.message:
                    g["text"] = (g["text"] + "\n" + m.message).strip()
                if m.photo and len(g["images"]) < 6:
                    try:
                        g["images"].append(jpeg_b64(await client.download_media(m, file=bytes)))
                    except Exception as e:
                        print("img fail", e)
            batch = []
            for k in order:
                g = groups[k]; g.pop("_ids", None)
                if not g["text"] and not g["images"]:
                    continue
                batch.append(g)
                if len(batch) >= 8:
                    call("recallIngest", {"items": batch}); batch = []
            if batch:
                call("recallIngest", {"items": batch})
            print(f"✓ channel {chan_no}: {len(order)} new")

PARTS = int(os.environ.get("PROCESS_PARTS", "2"))   # كم خط تصحيح بنفس الوقت


def process_once():
    """يطلب من الموقع يصحح الجديد — كطلب ويب (ما ينحسب من حد الـ90 دقيقة اليومي للمشغلات)."""
    from concurrent.futures import ThreadPoolExecutor
    def one(part):
        try:
            return call("recallProcess", {"part": part, "parts": PARTS}, tries=2).get("left", 0)
        except Exception as e:
            print("!! process", part, type(e).__name__, e); return -2
    with ThreadPoolExecutor(PARTS) as ex:
        return list(ex.map(one, range(PARTS)))


async def main():
    ents = {}
    last_pull = None     # آخر سحب من القنوات (وقت الجهاز)
    done_req = 0         # آخر طلب «اسحب الحين» نفذناه (ملي ثانية من الموقع)
    async with TelegramClient(StringSession(SESSION), API_ID, API_HASH) as client:
        cycle = 0
        while True:
            cycle += 1
            t = time.time()
            # 📥 السحب كل ساعة (أو على طول لو الأدمن ضغطت «اسحب الحين») — والتصحيح يظل كل 5 دقايق
            state = None
            try:
                state = call("recallState", {}, tries=2)
            except Exception as e:
                print("!! state failed:", type(e).__name__, e)
            if state is not None:
                every = int(os.environ.get("PULL_EVERY_MIN") or state.get("pull_every") or 60)
                req = int(state.get("pull_req") or 0)
                due = last_pull is None or time.time() - last_pull >= every * 60
                asked = req > done_req and last_pull is not None
                if due or asked:
                    try:
                        await pull(client, ents, state)
                        last_pull = time.time()
                        done_req = max(done_req, req)
                        print("📥 سحب", "(طلب الأدمن)" if asked and not due else f"(كل {every} دقيقة)")
                    except Exception as e:
                        print("!! pull failed:", type(e).__name__, e)
            # 🧠 بعد السحب: نصحح على طول، ونكمل لو فيه باقي (لين نقرب من موعد السحب الجاي)
            for _ in range(3):
                left = await asyncio.to_thread(process_once)
                print("  تصحيح — باقي:", left)
                if not any(x > 0 for x in left) or time.time() - t > max(60, EVERY_MIN * 60 - 280):
                    break
            print(f"— دورة {cycle} خلصت ({int(time.time() - t)} ث)")
            if time.time() - START > LOOP_MIN * 60:
                break
            await asyncio.sleep(max(30, EVERY_MIN * 60 - (time.time() - t)))
    # لو القارئ وقف، الموقع يرجع يصحح لحاله كل 10 دقايق (recallsWork) بعد 12 دقيقة

if __name__ == "__main__":
    asyncio.run(main())
