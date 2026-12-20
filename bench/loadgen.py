"""Loopback benchmark. Each sample owns a fresh shop process, SQLite file and cache."""
import argparse
import asyncio
from collections import Counter
from contextlib import closing
import json
from multiprocessing import get_context
from pathlib import Path
import secrets
import socket
import sqlite3
import statistics
import sys
import tempfile
import time

import httpx
import psutil

ROOT = Path(__file__).resolve().parents[1]
SKU = "WINTER-BLANKET"


def serve(pipe, directory, mode):
    import uvicorn
    sys.path.insert(0, str(ROOT / "examples/festival_shop"))
    from demo_app.main import app
    from demo_app.seed import seed_database
    from delivery_mock.main import app as delivery
    from speedthinking.runtime import configure, get_sink, issue_demo_token
    from speedthinking.config import STConfig

    async def run():
        database = str(Path(directory) / "bench.db")
        seed_database(database)
        with closing(sqlite3.connect(database)) as db:
            db.execute("UPDATE products SET stock=10000000")
            db.commit()
        cfg = STConfig(mode="off" if mode == "off" else "record",
                       sink="aws" if mode == "aws" else "local", spool_dir=directory)
        configure(config=cfg, db_path=database, jwt_secret=secrets.token_hex(32),
                  http_transport=httpx.ASGITransport(app=delivery))
        server = uvicorn.Server(uvicorn.Config(app, access_log=False, log_level="error"))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            task = asyncio.create_task(server.serve(sockets=[sock]))
            while not server.started:
                if task.done():
                    raise RuntimeError("Startup failed")
                await asyncio.sleep(.02)
            pipe.send((sock.getsockname()[1], issue_demo_token(sub="u-cust-1")))
            peak = rss = 0
            process = psutil.Process()
            while not pipe.poll():
                peak = max(peak, getattr(getattr(get_sink(), "ring", None), "bytes", 0))
                rss = max(rss, process.memory_info().rss)
                await asyncio.sleep(.1)
            pipe.recv()
            server.should_exit = True
            await task
            pipe.send((rss, peak))

    asyncio.run(run())


async def sample(mode, args):
    ctx = get_context("spawn")
    with tempfile.TemporaryDirectory() as tmp:
        parent, child = ctx.Pipe()
        proc = ctx.Process(target=serve, args=(child, tmp, mode))
        proc.start()
        child.close()
        try:
            if not parent.poll(30):
                raise RuntimeError("Shop did not start")
            port, token = parent.recv()
            async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False,
                                         timeout=15, limits=httpx.Limits(max_connections=args.clients,
                                         max_keepalive_connections=args.clients)) as client:
                async def load(seconds):
                    latencies, counts = [], Counter()
                    start = time.perf_counter()
                    end = start + seconds

                    async def user(index):
                        while time.perf_counter() < end:
                            then = time.perf_counter()
                            try:
                                if index % 10 in (2, 5, 8):
                                    response = await client.post("/orders/checkout", json=dict(sku=SKU, qty=1),
                                                                 headers={"authorization": "Bearer " + token})
                                else:
                                    response = await client.get("/products/" + SKU)
                                counts[str(response.status_code)] += 1
                            except httpx.HTTPError:
                                counts["transport"] += 1
                            latencies.append((time.perf_counter() - then) * 1000)
                            index += 1

                    await asyncio.gather(*(user(i) for i in range(args.clients)))
                    return sorted(latencies), counts, time.perf_counter() - start

                await load(args.warmup)
                times, statuses, elapsed = await load(args.seconds)
            parent.send("stop")
            if not parent.poll(20):
                raise RuntimeError("Shop shutdown timed out")
            rss, ring = parent.recv()
            return dict(mode=mode, rps=round(len(times)/elapsed, 2), statuses=statuses,
                        errors=len(times)-statuses["200"], rss_mib=round(rss/2**20, 2),
                        ring_bytes=ring, **{f"p{p}_ms": round(times[(len(times)-1)*p//100], 2)
                                            for p in (50, 95, 99)})
        finally:
            proc.join(3)
            if proc.is_alive():
                proc.terminate()
                proc.join()
            parent.close()


async def main(args):
    modes = ["off", "local"] + (["aws"] if args.aws else [])
    if args.aws:
        import os
        if not all(os.getenv(k) for k in ("ST_API_URL", "ST_API_KEY")):
            raise SystemExit("Configure AWS before selecting --aws")
    results = []
    for i in range(args.repeats):
        for mode in (modes if i % 2 == 0 else reversed(modes)):
            result = await sample(mode, args)
            results.append(result)
            print(json.dumps(result), flush=True)
    def median(mode, key):
        return statistics.median(r[key] for r in results if r["mode"] == mode)
    comparison = {mode: dict(rps_drop_pct=round(100*(1-median(mode,"rps")/median("off","rps")),2),
                             rss_delta_mib=round(median(mode,"rss_mib")-median("off","rss_mib"),2))
                  for mode in modes[1:]}
    report = dict(seconds=args.seconds, warmup=args.warmup, clients=args.clients,
                  samples=results, median_comparison=comparison)
    if args.output:
        Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")
    print(json.dumps(comparison))
    if any(r["errors"] for r in results):
        raise SystemExit("Errors observed. Inspect the response mix before comparing.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--clients", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output")
    parser.add_argument("--aws", action="store_true", help="also enable AWS recording (may upload failures)")
    options = parser.parse_args()
    if min(options.seconds, options.clients, options.repeats) <= 0 or options.warmup < 0:
        parser.error("Use positive durations, clients and repeats")
    asyncio.run(main(options))
