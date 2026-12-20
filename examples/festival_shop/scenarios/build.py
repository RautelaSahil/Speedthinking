"""Build isolated demo sources from the checked-in shop. Never patch live code."""
from pathlib import Path
import shutil
import sys
from textwrap import indent

SHOP = Path(__file__).resolve().parents[1] / "demo_app"


def build(root: Path, variant: str):
    target = root / "demo_app"
    target.mkdir(parents=True, exist_ok=False)
    for path in SHOP.glob("*.py"):
        shutil.copyfile(path, target / path.name)
    checkout = target / "checkout.py"
    code = checkout.read_text(encoding="utf8")

    def replace(old, new):
        nonlocal code
        if code.count(old) != 1:
            raise ValueError("shop source changed, review demo patches")
        code = code.replace(old, new)

    if variant in ("late", "fixed", "wrong"):
        start = code.index("    if coupon_exp is not None")
        check = code[start:code.index("\n\n", start)]
        replace(check, "")
        if variant == "late":
            marker = '    deps.cache.set(cache_key, int(cached_stock) - qty, 300.0)'
            replace(marker, indent(check, "    ") + "\n\n" + marker)
    if variant in ("fixed", "wrong"):
        correct = variant == "fixed"
        error = "delivery_unavailable" if correct else "unknown"
        replace("    eta = datetime", '    if quote["eta_days"] is None:\n'
                '        from fastapi.responses import JSONResponse\n'
                f'        return JSONResponse({{"error": "{error}"}}, status_code=502)\n'
                '    eta = datetime')
        replace('            raise InventoryStateError("stock mismatch")',
                ('            deps.cache.delete(cache_key)\n' if correct else '') +
                '            raise HTTPException(status_code=409, detail="out_of_stock")')
        if not correct:
            replace('"total": total,', '"total": total + 1,')
    elif variant == "unseen":
        replace('raise InventoryStateError("stock mismatch")', 'raise ArithmeticError("unseen")')
    elif variant not in ("late", "original"):
        raise ValueError("unknown variant")
    checkout.write_text(code, encoding="utf8")


if __name__ == "__main__":
    build(Path(sys.argv[1]), sys.argv[2])
