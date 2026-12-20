"""Verify the recorded late-expiry transaction using independently derived totals."""


def check(result):
    events = result.matched
    clocks = [e.result["value"] for e in events if e.kind == "clock" and e.op == "now"]
    rows = [row for e in events if e.op == "query" for row in e.result["rows"]]
    coupons = [r for r in rows if "pct" in r]
    products = [r for r in rows if "price" in r]
    writes = [e for e in events if e.op == "execute"]
    if len(clocks) != 2 or len(coupons) != 1 or len(products) != 1 or len(writes) != 2:
        return list(check.check_names)
    coupon, product = coupons[0], products[0]
    qty = result.request["qty"]
    total = round(product["price"] * qty * (1 - coupon["pct"] / 100), 2)
    update, insert = writes
    effects = dict(result.proposed)
    checks = {
        "valid_at_start": clocks[0] <= coupon["expires_at"] < clocks[1],
        "discounted_response": result.status == 200 and isinstance(result.body, dict)
                               and result.body.get("total") == total,
        "discounted_insert": update.args["sql"].startswith("update products ")
                             and insert.args["sql"].startswith("insert into orders ")
                             and insert.args["params"][4] == total
                             and all(e.result["rowcount"] == 1 for e in writes)
                             and any(e.kind == "rand" for e in events),
        "commit_requested": "db.commit" in effects,
        "stock_refreshed": effects.get("cache.set", {}).get("value") == product["stock"] - qty,
    }
    return [key for key, passed in checks.items() if not passed]


check.effects = ("db.commit", "cache.set")
check.check_names = ("evidence", "valid_at_start", "discounted_response", "discounted_insert",
                     "commit_requested", "stock_refreshed")
