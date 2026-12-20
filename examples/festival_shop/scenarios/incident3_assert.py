"""Require a rolled-back stock update and invalidation of the stale key."""


def check(result):
    writes = [e for e in result.matched if e.op == "execute"]
    key = "stock:" + result.request["sku"]
    checks = {
        "out_of_stock": result.status == 409 and result.body == {"detail": "out_of_stock"},
        "zero_update_no_insert": len(writes) == 1 and writes[0].args["sql"].startswith("update products ")
                                 and writes[0].result["rowcount"] == 0,
        "rolled_back": any(e.op == "rollback" for e in result.matched),
        "stale_key_invalidated": result.proposed == (("cache.delete", {"key": key}),),
    }
    return [key for key, passed in checks.items() if not passed]


check.effects = ("cache.delete",)
check.check_names = ("out_of_stock", "zero_update_no_insert", "rolled_back", "stale_key_invalidated")
