"""
Recorder: saves live Binance market data to files, exactly as received.

Big idea: we save the RAW messages and do all the clever work (rebuilding the
order book, simulating quotes) later, offline. If we find a bug in the clever
part, we fix it and rerun. If the recorder itself were clever and buggy, the
data would be lost forever. So the recorder is deliberately dumb and careful.

What it records, for each symbol:
  - depth:      every change to the order book, batched every 100ms
  - trade:      every single trade (price, size, who was the aggressor)
  - bookTicker: every change to the best bid / best ask and their sizes
  - snapshot:   a full copy of the top 1000 book levels, fetched every
                5 minutes and after every reconnect. This is our "ground truth"
                to start the book rebuild from and to check it against.

Every saved line looks like:  {"recv_ns": <my Mac's clock>, "data": <Binance message>}
We keep both clocks: Binance's timestamp (inside "data") is the truth for
ordering events; my Mac's clock lets us measure delays and spot problems.

Run it with:  uv run python src/market_making_study/recorder.py

If the Mac loses power mid-write, the last file of that hour can end abruptly.
Whatever reads these files later must keep the lines it could read and skip
the broken tail, not crash.
"""

import asyncio
import gzip
import json
import logging
import signal
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import websockets

# ---------------------------------------------------------------- settings
SYMBOLS = ["BTCUSDT", "DOTUSDT", "AAVEUSDT"]
STREAM_KINDS = ["depth@100ms", "trade", "bookTicker"]
SNAPSHOT_EVERY_SECONDS = 300  # full book copy every 5 minutes
SNAPSHOT_LEVELS = 1000
FLUSH_EVERY_SECONDS = 5  # push buffered data to disk this often

WS_URL = "wss://stream.binance.com:9443/stream?streams=" + "/".join(
    f"{s.lower()}@{k}" for s in SYMBOLS for k in STREAM_KINDS
)
REST_URL = "https://api.binance.com/api/v3/depth?symbol={symbol}&limit={limit}"

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data" / "raw"
LOG_DIR = PROJECT_ROOT / "logs"

log = logging.getLogger("recorder")


# ---------------------------------------------------------------- file writing
class HourlyWriter:
    """Writes lines into one gzip file per (hour, symbol, kind).

    Example file: data/raw/2026-12-06/14_BTCUSDT_trade.jsonl.gz
    A new file starts every hour, so one corrupted file only costs one hour.
    Files are opened in append mode, so a restart in the same hour just adds on.
    """

    def __init__(self, root: Path):
        self.root = root
        self.files = {}  # (hour_label, symbol, kind) -> open gzip file

    def write(self, symbol: str, kind: str, record: dict) -> None:
        now = datetime.now(timezone.utc)
        hour_label = now.strftime("%Y-%m-%d/%H")
        key = (hour_label, symbol, kind)
        if key not in self.files:
            self.close_old(hour_label)
            day, hour = hour_label.split("/")
            folder = self.root / day
            folder.mkdir(parents=True, exist_ok=True)
            path = folder / f"{hour}_{symbol}_{kind}.jsonl.gz"
            self.files[key] = gzip.open(path, "at", encoding="utf-8")
        self.files[key].write(json.dumps(record, separators=(",", ":")) + "\n")

    def close_old(self, current_hour: str) -> None:
        for key in [k for k in self.files if k[0] != current_hour]:
            self.files.pop(key).close()

    def flush(self) -> None:
        for f in self.files.values():
            f.flush()

    def close_all(self) -> None:
        for f in self.files.values():
            f.close()
        self.files.clear()


# ---------------------------------------------------------------- gap checks
class GapChecker:
    """Spots missing data while recording, so we know about holes early.

    - depth:  each message covers update IDs U..u. The next one must start at
              u + 1. If it doesn't, some book changes were lost.
    - trade:  trade IDs go 1, 2, 3... A jump means trades were lost.
    After a reconnect we expect a jump, so we reset instead of complaining.
    """

    def __init__(self):
        self.last_depth_u = {}
        self.last_trade_id = {}
        self.gap_count = 0

    def reset(self) -> None:
        self.last_depth_u.clear()
        self.last_trade_id.clear()

    def check(self, symbol: str, kind: str, data: dict) -> None:
        if kind == "depth":
            prev = self.last_depth_u.get(symbol)
            if prev is not None and data["U"] != prev + 1:
                self.report(symbol, kind, f"expected U={prev + 1}, got U={data['U']}")
            self.last_depth_u[symbol] = data["u"]
        elif kind == "trade":
            prev = self.last_trade_id.get(symbol)
            if prev is not None and data["t"] != prev + 1:
                self.report(symbol, kind, f"expected t={prev + 1}, got t={data['t']}")
            self.last_trade_id[symbol] = data["t"]

    def report(self, symbol: str, kind: str, detail: str) -> None:
        self.gap_count += 1
        log.warning("GAP %s %s: %s", symbol, kind, detail)


# ---------------------------------------------------------------- snapshots
def fetch_snapshot(symbol: str) -> dict:
    """Ask Binance's REST API for a full copy of the book (blocking call)."""
    url = REST_URL.format(symbol=symbol, limit=SNAPSHOT_LEVELS)
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.load(resp)


async def save_snapshots(writer: HourlyWriter) -> None:
    for symbol in SYMBOLS:
        try:
            # to_thread: do the slow web request without freezing the live stream
            snap = await asyncio.to_thread(fetch_snapshot, symbol)
            writer.write(symbol, "snapshot", {"recv_ns": time.time_ns(), "data": snap})
        except Exception as exc:
            log.warning("snapshot failed for %s: %s", symbol, exc)


async def snapshot_loop(writer: HourlyWriter) -> None:
    while True:
        await asyncio.sleep(SNAPSHOT_EVERY_SECONDS)
        await save_snapshots(writer)


async def flush_loop(writer: HourlyWriter, counts: dict, gaps: GapChecker) -> None:
    """Every few seconds push data to disk; every minute log a heartbeat."""
    last_heartbeat = time.time()
    while True:
        await asyncio.sleep(FLUSH_EVERY_SECONDS)
        writer.flush()
        if time.time() - last_heartbeat >= 60:
            log.info("heartbeat: messages last minute=%s gaps_total=%d", dict(counts), gaps.gap_count)
            counts.clear()
            last_heartbeat = time.time()


# ---------------------------------------------------------------- main loop
async def stream_forever(writer: HourlyWriter, counts: dict, gaps: GapChecker) -> None:
    """Connect, record, and reconnect whenever the connection drops.

    Binance closes every connection after 24 hours, and Wi-Fi blips happen, so
    disconnects are normal. We wait a little longer after each failure
    (1s, 2s, 4s ... up to 60s) so we don't hammer the server.
    """
    wait = 1
    while True:
        try:
            async with websockets.connect(WS_URL, max_size=2**22) as ws:
                log.info("connected")
                gaps.reset()
                # fresh snapshots right after connecting: needed to rebuild the book
                asyncio.create_task(save_snapshots(writer))
                wait = 1
                async for raw in ws:
                    recv_ns = time.time_ns()
                    msg = json.loads(raw)
                    data = msg["data"]
                    symbol_lower, kind = msg["stream"].split("@", 1)
                    kind = kind.split("@")[0]  # "depth@100ms" -> "depth"
                    symbol = symbol_lower.upper()
                    gaps.check(symbol, kind, data)
                    writer.write(symbol, kind, {"recv_ns": recv_ns, "data": data})
                    counts[kind] = counts.get(kind, 0) + 1
        except Exception as exc:
            log.warning("disconnected (%s: %s); reconnecting in %ss", type(exc).__name__, exc, wait)
            writer.flush()
            await asyncio.sleep(wait)
            wait = min(wait * 2, 60)


async def main() -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(LOG_DIR / "recorder.log"), logging.StreamHandler()],
    )
    log.info("starting; symbols=%s", SYMBOLS)
    writer = HourlyWriter(DATA_DIR)
    counts: dict = {}
    gaps = GapChecker()

    # Stop cleanly on Ctrl+C (SIGINT) or when macOS asks us to stop (SIGTERM).
    # "Cleanly" matters: a gzip file that is not closed properly ends abruptly.
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    workers = asyncio.gather(
        stream_forever(writer, counts, gaps),
        snapshot_loop(writer),
        flush_loop(writer, counts, gaps),
    )
    await stop.wait()
    log.info("stopping")
    workers.cancel()
    try:
        await workers
    except asyncio.CancelledError:
        pass
    writer.close_all()
    log.info("stopped cleanly")


if __name__ == "__main__":
    asyncio.run(main())
