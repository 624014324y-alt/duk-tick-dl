#!/usr/bin/env python3
# Dukascopy hourly tick file shard downloader for GitHub Actions.
# Reads manifest.json.gz (list of [y, m0, d, h]), takes its shard, downloads to out/.
import os, sys, time, json, gzip, random, threading, queue, urllib.request, urllib.error

SHARD = int(os.environ.get("SHARD", "0"))
SHARDS = int(os.environ.get("SHARDS", "60"))
BASE = "https://datafeed.dukascopy.com/datafeed/XAUUSD/{y}/{m:02d}/{d:02d}/{h:02d}h_ticks.bi5"
OUT = "out"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)", "Accept": "*/*"}

with gzip.open("manifest.json.gz", "rt") as f:
    tasks = json.load(f)
mine = [t for i, t in enumerate(tasks) if i % SHARDS == SHARD]
print(f"shard {SHARD}/{SHARDS}: {len(mine)} files", flush=True)

opener = urllib.request.build_opener()
opener.addheaders = [("User-Agent", UA["User-Agent"]), ("Accept", "*/*")]

def fetch(url, tries=5):
    delay = 2.0
    for i in range(tries):
        try:
            with opener.open(url, timeout=30) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return b""
            if e.code in (503, 429):
                time.sleep(delay + random.random()); delay = min(delay * 2, 45); continue
            time.sleep(delay); delay = min(delay * 2, 45)
        except Exception:
            time.sleep(delay); delay = min(delay * 2, 45)
    return None

stats = {"ok": 0, "nf": 0, "fail": 0}
slock = threading.Lock()
stop = threading.Event()
failed = []

def worker(q):
    while not stop.is_set():
        try:
            t = q.get_nowait()
        except queue.Empty:
            return
        y, m0, d, h = t
        folder = os.path.join(OUT, f"{y:04d}", f"{m0:02d}", f"{d:02d}")
        fpath = os.path.join(folder, f"{h:02d}h.bi5")
        if os.path.exists(fpath):
            with slock: stats["ok"] += 1
            q.task_done(); continue
        data = fetch(BASE.format(y=y, m=m0, d=d, h=h))
        with slock:
            if data is None:
                stats["fail"] += 1; failed.append(t)
            elif len(data) == 0:
                stats["nf"] += 1
            else:
                os.makedirs(folder, exist_ok=True)
                with open(fpath, "wb") as f:
                    f.write(data)
                stats["ok"] += 1
        q.task_done()

q = queue.Queue()
for t in mine:
    q.put(t)
NW = 14
ths = [threading.Thread(target=worker, args=(q,), daemon=True) for _ in range(NW)]
for t in ths:
    t.start()
t0 = time.time()
last = 0
while any(t.is_alive() for t in ths):
    time.sleep(60)
    with slock:
        done = stats["ok"] + stats["nf"] + stats["fail"]
    rate = (done - last) / 60.0
    last = done
    print(f"progress {done}/{len(mine)} rate {rate:.1f}/s elapsed {int(time.time()-t0)}s", flush=True)
    if time.time() - t0 > 300 * 60:  # hard cap 5h, leave time for artifact upload
        stop.set()
        break
for t in ths:
    t.join(timeout=30)
with open("failed.txt", "w") as f:
    for t in failed:
        f.write(json.dumps(t) + "\n")
print(f"DONE ok={stats['ok']} nf={stats['nf']} fail={stats['fail']}", flush=True)
