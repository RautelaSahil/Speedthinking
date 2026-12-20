"""Read-only local probes. No archive, browser input or redirect chooses a target."""
import asyncio
import json
import os
import re
import shutil
import subprocess
import time

import httpx

from speedthinking.jobs import IMAGE
from speedthinking.activity import destination, log, project, snapshot
from speedthinking.store import LocalStore
from speedthinking.cloud import AwsStore


def finch_status():
    exe = shutil.which("finch")
    if not exe:
        return "Not installed"
    try:
        result = subprocess.run([exe, "image", "inspect", IMAGE], timeout=10,
                                env={k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "ST_"))},
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return "Ready" if result.returncode == 0 else "VM or image unavailable"
    except (OSError, subprocess.TimeoutExpired):
        return "Unavailable"


def storage_status(store):
    if not isinstance(store, LocalStore):
        return "Unknown"
    try:
        with os.scandir(store.root) as entries:
            next(entries, None)
        return "Readable"
    except FileNotFoundError:
        return "No directory yet"
    except OSError:
        return "Unavailable"


async def probe(client, name, port, fields, expected=None):
    try:
        return await asyncio.wait_for(_probe(client, name, port, fields, expected), timeout=1.5)
    except asyncio.TimeoutError:
        return dict(name=name, url=f"http://127.0.0.1:{port}/", status="Offline", checks={})


async def _probe(client, name, port, fields, expected):
    url = f"http://127.0.0.1:{port}/"
    status = "Offline"
    checks = {}
    uploads = None
    recorder = None
    events = []
    try:
        async with client.stream("GET", url + "health?events=true") as response:
            status = "Unverified"
            if response.status_code == 200 and response.headers.get("content-type") == "application/json":
                payload = bytearray()
                async for chunk in response.aiter_raw():
                    payload.extend(chunk)
                    if len(payload) > 32768:
                        raise ValueError
                data = json.loads(payload)
                if data.get("service") == name:
                    checks = {key: data[key] for key, allowed in fields.items()
                              if isinstance(data.get(key), str) and data[key] in allowed}
                    status = "Online" if len(checks) == len(fields) else "Unverified"
                    events = project(data.get("activity"), "shop" if "Recorder" in fields else "delivery",
                                     data.get("instance"))
                    if "Recorder" in fields:
                        target = data.get("destination")
                        if not isinstance(target, str) or not re.fullmatch(r"(aws|local)-[a-f0-9]{16}", target):
                            status = "Unverified"
                        elif expected and target != expected:
                            checks["Storage"] = "Mismatch"
                        if data.get("delivery_match") is False:
                            checks["Delivery"] = "Mismatch"
                        if "Mismatch" in checks.values() or "Unavailable" in checks.values():
                            status = "Degraded"
                        instance = data.get("instance")
                        if isinstance(instance, str) and re.fullmatch("[a-f0-9]{12}", instance):
                            recorder = dict(instance=instance)
                            for field in ("recorded", "last_recorded", "remaining_ms", "diagnostics_dropped"):
                                value = data.get(field)
                                if type(value) in (float, int) and 0 <= value < 10**15:
                                    recorder[field] = value
                    stats = data.get("uploads")
                    if isinstance(stats, dict) and all(type(stats.get(k)) is int and 0 <= stats[k] < 10**9
                                                       for k in ("pending", "failed", "published")):
                        uploads = {k: stats[k] for k in ("pending", "failed", "published")}
                        uploads["degraded"] = bool(stats.get("error"))
                        confirmed = stats.get("confirmed_at")
                        receipt = stats.get("receipt")
                        if (type(confirmed) in (float, int) and 0 < confirmed <= time.time()
                                and isinstance(receipt, dict) and isinstance(receipt.get("incident"), str)
                                and re.fullmatch("ST-[a-f0-9]{8}", receipt["incident"])):
                            uploads.update(confirmed_at=confirmed, incident=receipt["incident"])
                        if uploads["failed"] or uploads["degraded"]:
                            status = "Degraded"
    except (httpx.HTTPError, ValueError, AttributeError, RecursionError):
        pass
    return dict(name=name, url=url, status=status, checks=checks, uploads=uploads, recorder=recorder,
                activity=events)


class Health:
    def __init__(self, integration, store):
        self.integration = integration
        self.store = store
        self.finch = "Checking"
        self.target = (destination("aws", store.root, store.base) if isinstance(store, AwsStore)
                       else destination("local", store.root) if isinstance(store, LocalStore) else None)
        self.previous = {}
        self.last_seen = {}
        self.history = {}

    async def monitor(self):
        while True:
            self.finch = await asyncio.to_thread(finch_status)
            await asyncio.sleep(20)

    async def snapshot(self):
        async with httpx.AsyncClient(trust_env=False, timeout=0.8) as client:
            services = await asyncio.gather(*(probe(client, *spec, expected=self.target)
                                              for spec in self.integration.services))
        timeline = snapshot("dashboard")
        for service in services:
            key = service["name"]
            events = service.pop("activity", [])
            if service["status"] in ("Online", "Degraded"):
                self.last_seen[key] = time.time()
                self.history[key] = events
            else:
                service.update(checks={}, recorder=None, uploads=None)
            service["seen"] = self.last_seen.get(key)
            timeline.extend(self.history.get(key, []))
            checks = service["checks"]
            uploads = service.get("uploads") or {}
            instance = (service.get("recorder") or {}).get("instance")
            state = (service["status"], checks, uploads, instance)
            if self.previous.get(key) != state:
                self.previous[key] = state
                log("service", port=service["url"].split(":")[-1].strip("/"), shop_instance=instance,
                    status=service["status"], recorder=checks.get("Recorder"), storage=checks.get("Storage"),
                    delivery=checks.get("Delivery"), mode=checks.get("Quote mode"),
                    pending=uploads.get("pending"), failed=uploads.get("failed"), published=uploads.get("published"))
        timeline.sort(key=lambda row: (row["at"], row["seq"]), reverse=True)
        result = dict(name=self.integration.name, services=services, finch=self.finch, destination=self.target,
                      activity=timeline, observed=time.time())
        if isinstance(self.store, AwsStore):
            return dict(result, source=self.store.source, storage=self.store.status, synced=self.store.synced)
        return dict(result, source="Local store", storage=await asyncio.to_thread(storage_status, self.store))
