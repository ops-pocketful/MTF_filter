import asyncio, json, re, os, sys, argparse, subprocess, time, threading
from datetime import datetime
from pathlib import Path
from http.server import HTTPServer, SimpleHTTPRequestHandler
import websockets
from websockets import serve

# ── Args ──────────────────────────────────────────────────────────────────────
ap = argparse.ArgumentParser(description="MTF WebSocket Bridge")
ap.add_argument("--exe",  default="", help=r"Path to MTF exe  e.g. E:\mtforder-logs\mtf-order.exe")
ap.add_argument("--log",  default="", help="Path to log file to tail")
ap.add_argument("--port", default=8080, type=int, help="WebSocket port (HTTP dashboard = port+1)")
args = ap.parse_args()

# ── State ─────────────────────────────────────────────────────────────────────
clients       = set()
order_history = []
order_id      = 0
loop          = None
seen_orders   = set()   # dedup by oms_order_id to avoid duplicate logs

# ── Parser ────────────────────────────────────────────────────────────────────
TIME_RE = re.compile(r'time="([^"]+)"')
MSG_RE  = re.compile(r'msg="MTF order detected ---- (.*)"$')

def extract_json(line: str) -> dict | None:
    m = MSG_RE.search(line.strip())
    if not m:
        return None
    blob = m.group(1)

    # strip outer quotes:  "{ ... }" → { ... }
    if blob.startswith('"') and blob.endswith('"'):
        blob = blob[1:-1]

    # try three unescape levels (relay file adds extra layers of escaping)
    candidates = [
        blob.replace('\\"', '"'),                           # single-escaped
        blob.replace('\\\\"', '"').replace('\\"', '"'),     # double-escaped
        blob,                                               # raw (already valid JSON)
    ]
    for c in candidates:
        c = c.strip()
        if c.startswith('{'):
            try:
                return json.loads(c)
            except Exception:
                continue
    return None

def parse_line(line: str) -> dict | None:
    global order_id
    raw = extract_json(line)
    if not raw:
        return None

    ts = datetime.now().strftime("%H:%M:%S")
    m = TIME_RE.search(line)
    if m:
        try:
            ts = datetime.fromisoformat(m.group(1)).strftime("%H:%M:%S")
        except Exception:
            pass

    avg_price  = float(raw.get("average_price") or raw.get("price") or 0)
    filled_qty = int(raw.get("filled_quantity") or raw.get("quantity") or 0)
    symbol     = (raw.get("trading_symbol") or "").replace("-EQ", "")

    # deduplicate — exe writes same order to both stdout & stderr
    oms_id = raw.get("oms_order_id", "") or raw.get("exchange_order_id", "")
    if oms_id and oms_id in seen_orders:
        return None
    if oms_id:
        seen_orders.add(oms_id)

    order_id += 1
    o = {
        "id":                str(order_id),
        "time":              ts,
        "client_id":         raw.get("client_id", ""),
        "login_id":          raw.get("login_id", ""),
        "symbol":            symbol,
        "side":              raw.get("order_side", ""),
        "quantity":          int(raw.get("quantity", 0)),
        "filled_qty":        filled_qty,
        "price":             float(raw.get("price", 0)),
        "avg_price":         avg_price,
        "value":             avg_price * filled_qty,
        "status":            raw.get("order_status", ""),
        "order_type":        raw.get("order_type", ""),
        "device":            raw.get("device", ""),
        "exchange":          raw.get("exchange", ""),
        "oms_order_id":      raw.get("oms_order_id", ""),
        "exchange_order_id": raw.get("exchange_order_id", ""),
        "product":           raw.get("product", ""),
        "validity":          raw.get("validity", ""),
        "rejection_reason":  raw.get("rejection_reason", ""),
        "mode":              raw.get("mode", ""),
    }
    print(f"  ✓ ORDER → client={o['client_id']}  side={o['side']}  "
          f"symbol={o['symbol']}  qty={o['filled_qty']}  value=₹{o['value']:.2f}")
    return o

# ── Broadcast ─────────────────────────────────────────────────────────────────
def broadcast(order: dict):
    order_history.append(order)
    msg = json.dumps({"type": "order", "data": order})
    if loop and clients:
        asyncio.run_coroutine_threadsafe(_do_broadcast(msg), loop)

async def _do_broadcast(msg: str):
    dead = set()
    for ws in list(clients):
        try:
            await ws.send(msg)
        except Exception:
            dead.add(ws)
    clients.difference_update(dead)

# ── WebSocket handler ─────────────────────────────────────────────────────────
async def ws_handler(ws):
    clients.add(ws)
    print(f"[ws] Browser connected  ({len(clients)} active)")
    try:
        for o in order_history:                        # replay history
            await ws.send(json.dumps({"type": "order", "data": o}))
        await ws.wait_closed()
    finally:
        clients.discard(ws)
        print(f"[ws] Browser disconnected ({len(clients)} active)")

# ── Process a single log line ─────────────────────────────────────────────────
def process_line(line: str):
    line = line.strip()
    if not line:
        return
    print(line)
    o = parse_line(line)
    if o:
        broadcast(o)

# ── Exe runner (writes to relay file, tails relay file) ───────────────────────
def run_exe(exe_path: str):
    relay = exe_path + ".relay.log"
    print(f"[bridge] Relay log : {relay}")
    while True:
        print(f"[bridge] Starting  : {exe_path}")
        try:
            open(relay, "w").close()          # truncate
            with open(relay, "a") as rf:
                flags = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
                proc  = subprocess.Popen([exe_path], stdout=rf, stderr=rf,
                                         creationflags=flags)
            print(f"[bridge] Exe PID   : {proc.pid}")
            _tail_until(relay, proc)
            proc.wait()
        except Exception as e:
            print(f"[bridge] Error: {e}")
        print("[bridge] Restarting in 3 s…")
        time.sleep(3)

def _tail_until(path: str, proc):
    offset = 0
    while proc.poll() is None:
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                f.seek(offset)
                for line in f:
                    process_line(line)
                offset = f.tell()
        except Exception:
            pass
        time.sleep(0.2)
    # drain after exit
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            f.seek(offset)
            for line in f:
                process_line(line)
    except Exception:
        pass

# ── Log file tailer ───────────────────────────────────────────────────────────
def tail_log(path: str):
    print(f"[tail] Watching: {path}")
    try:
        offset = os.path.getsize(path)
    except Exception:
        offset = 0
    while True:
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                f.seek(offset)
                for line in f:
                    process_line(line)
                offset = f.tell()
        except Exception:
            pass
        time.sleep(0.2)

# ── Stdin reader ──────────────────────────────────────────────────────────────
def read_stdin():
    print("[bridge] Stdin mode — pipe your exe output here")
    for line in sys.stdin:
        process_line(line)

# ── HTTP server (serves dashboard.html) ───────────────────────────────────────
class Handler(SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        if self.path in ("/", ""):
            self.path = "/dashboard.html"
        super().do_GET()

def run_http(port: int):
    os.chdir(Path(__file__).parent)
    HTTPServer(("", port), Handler).serve_forever()

# ── Main ──────────────────────────────────────────────────────────────────────
async def main():
    global loop
    loop = asyncio.get_event_loop()

    # input thread
    if args.exe:
        t = threading.Thread(target=run_exe,   args=(args.exe,), daemon=True)
    elif args.log:
        t = threading.Thread(target=tail_log,  args=(args.log,), daemon=True)
    else:
        t = threading.Thread(target=read_stdin, daemon=True)
    t.start()

    # HTTP dashboard on port+1
    http_port = args.port + 1
    threading.Thread(target=run_http, args=(http_port,), daemon=True).start()

    ws_url   = f"ws://localhost:{args.port}"
    http_url = f"http://localhost:{http_port}"
    print(f"\n{'='*50}")
    print(f"  WebSocket  →  {ws_url}")
    print(f"  Dashboard  →  {http_url}  ← open this in browser")
    print(f"{'='*50}\n")

    async with serve(ws_handler, "0.0.0.0", args.port):
        try:
            await asyncio.Future()  # run forever until Ctrl+C
        except asyncio.CancelledError:
            pass  # clean shutdown

if __name__ == "__main__":
    asyncio.run(main())
