"""A failed delivery quote must not create or charge an order."""


def check(result):
    unavailable = any(e.kind == "http_out" and e.result["body"]["eta_days"] is None
                      for e in result.matched)
    checks = {
        "null_eta_consumed": unavailable,
        "handled_delivery_error": result.status == 502 and result.body == {"error": "delivery_unavailable"},
        "no_order_write": not any(e.op == "execute" for e in result.matched) and not result.proposed,
    }
    return [key for key, passed in checks.items() if not passed]


check.check_names = ("null_eta_consumed", "handled_delivery_error", "no_order_write")
