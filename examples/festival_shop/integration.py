"""Trusted local registry and display policy for the Festival Shop example."""
from datetime import datetime, timezone
from pathlib import Path

from dashboard.api.workspace import Workspace
from speedthinking.jobs import Entry
from .scenarios.build import build

ROOT = Path(__file__).resolve().parent


def number(value):
    return value if type(value) in (int, float) else None


def display(data):
    if "valid" in data:
        return "Token valid" if data["valid"] else "Rejected"
    if "time" in data:
        return timestamp(data["time"]) + " UTC"
    if "expiry" in data and data["expiry"] is not None:
        return "Expires " + timestamp(data["expiry"])
    if data.get("hit") is False:
        return "Miss"
    if "stock" in data:
        return "Masked" if data["stock"] is None else f'{data["stock"]} in stock'
    if "affected" in data:
        return f'{data["affected"]} row' + ("" if data["affected"] == 1 else "s")
    if "status" in data:
        eta = "null" if data.get("eta") is None else f'{data["eta"]} days'
        return str(data["status"]) + (" · ETA " + eta if "eta" in data else "")
    if "bytes" in data:
        return f'{data["bytes"]} bytes'
    if "rows" in data:
        return f'{data["rows"]} rows'


def operation(e):
    a, r = e.args, e.result or {}
    data = {}
    label = e.op.capitalize()
    if e.error:
        label = "Dependency error"
    elif e.kind == "auth":
        label = "Verify token"
        data["valid"] = r["valid"]
    elif e.kind == "clock":
        data["time"] = r["value"]
    elif e.kind == "rand":
        data["bytes"] = number(a.get("nbytes"))
    elif e.kind == "cache":
        if e.op == "get":
            label = "Read stock"
            data.update(hit=r["hit"], stock=number(r["value"]))
        elif e.op == "set":
            label = "Store stock"
            data["stock"] = number(a["value"])
        else:
            label = "Invalidate stock"
    elif e.kind == "db":
        if e.op == "query":
            label = "Read rows"
            data["rows"] = r["rowcount"]
            row = next(iter(r["rows"]), {})
            if "stock" in row:
                label = "Read stock"
                data["stock"] = number(row["stock"])
            if "expires_at" in row:
                label = "Read coupon"
                data["expiry"] = number(row["expires_at"])
        elif e.op == "execute":
            label = "Insert order" if a["sql"].startswith("insert") else "Update stock"
            data["affected"] = r["rowcount"]
    elif e.kind == "http_out":
        data["status"] = r["status_code"]
        if a["url"].endswith("/quote"):
            label = "Delivery quote"
            if isinstance(r["body"], dict) and "eta_days" in r["body"]:
                data["eta"] = number(r["body"]["eta_days"])
    return dict(seq=e.seq, kind=e.kind, op=e.op, label=label, data=data, display=display(data))


def timestamp(n):
    try:
        return datetime.fromtimestamp(n, timezone.utc).strftime("%H:%M:%S.%f")[:-3]
    except (OSError, TypeError, ValueError, OverflowError):
        return "Unknown"


class Festival(Workspace):
    name = "Festival Shop"
    spool = ROOT.parents[1] / "st_spool"
    services = (
        ("Festival Shop", 8000, {"Recorder": ("Ready", "Capturing", "Warming up", "Unavailable"),
                                 "SQLite": ("Ready", "Unavailable"), "Cache": ("Ready", "Unavailable")}),
        ("Delivery service", 9100, {"Quote mode": ("Normal", "Missing ETA", "Slow response")}),
    )
    routes = {"/products/WINTER-BLANKET": "View product", "/admin/inventory/adjust": "Adjust stock",
          "/admin/cache/refresh": "Refresh cache", "/orders/checkout": "Checkout"}
    sources = ("main.py", "checkout.py")
    candidates = ("wrong", "fixed")
    names = dict(original="Original", late="Original", unseen="Original",
                 wrong="Candidate A", fixed="Candidate B")
    checks = dict(zero_update_no_insert="Zero updated rows and no order insert",
                  stale_key_invalidated="Stale cache deletion requested",
                  out_of_stock="Out-of-stock response", rolled_back="Transaction rolled back")
    operation = staticmethod(operation)

    def register(self, folder):
        apps = {}
        for variant in self.names:
            build(folder / variant, variant)
            apps[variant] = Entry(folder / variant, "demo_app.main:app")
        checks = {name: Entry(ROOT, f"scenarios.incident{i}_assert:check")
                  for i, name in enumerate(("coupon", "delivery", "inventory"), 1)}
        return apps, checks

    def select(self, trigger, exc):
        profile = None
        original = "original"
        if trigger["path"] == "/orders/checkout":
            if exc == "InventoryStateError":
                profile = "inventory"
            elif exc == "TypeError" and any(c["data"].get("eta", False) is None for c in trigger["calls"]):
                profile = "delivery"
            elif exc == "DiscountExpiredError" and any(c["label"] == "Insert order" for c in trigger["calls"]):
                profile, original = "coupon", "late"
            elif exc == "ArithmeticError":
                original = "unseen"
        return original, profile

    def annotate(self, request, body):
        ops = request["calls"]
        qty = number(body.get("qty")) if isinstance(body, dict) else None
        if qty is not None:
            request["caption"] = f"Requested {qty} blanket" + ("" if qty == 1 else "s")

        def first(kind, key):
            return next((c["data"][key] for c in ops if c["kind"] == kind and key in c["data"]), None)

        clocks = [c["data"]["time"] for c in ops if "time" in c["data"]]
        expiry = first("db", "expiry")
        quote = next((c["data"] for c in ops if "eta" in c["data"]), {})
        cache, db = first("cache", "stock"), first("db", "stock")
        failed = request["exception"]
        if expiry is not None and len(clocks) >= 2:
            request["facts"] = [dict(label=label, value=timestamp(n))
                                for label, n in zip(("Checkout UTC", "Expires", "After quote"), (clocks[0], expiry, clocks[1]))]
            if failed == "DiscountExpiredError":
                request["outcome"] = "Coupon expired during checkout"
        elif "eta" in quote and quote["eta"] is None:
            request["facts"] = [dict(label="HTTP status", value=quote["status"]),
                                dict(label="eta_days", value="null", danger=True)]
            if failed:
                request["outcome"] = "Delivery returned a null ETA"
        elif cache is not None and db is not None:
            request["facts"] = [dict(label="Cache", value=cache, scale=max(1, cache, db)),
                                dict(label="SQLite", value=db, scale=max(1, cache, db), danger=cache != db)]
            if failed and cache != db and first("db", "affected") == 0:
                request["outcome"] = "Stock mismatch · 0 rows updated"
        if request["status"] == 409 and request["path"] == "/orders/checkout":
            request["outcome"] = "Out of stock · checkout rejected"


def festival():
    return Festival()
