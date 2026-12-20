"""Local command client. Only trusted developers may supply import references."""
import argparse
import asyncio
import json
from importlib.metadata import entry_points
import os
from pathlib import Path
import sys
import tempfile

from .jobs import Entry, launch
from .cloud import AwsStore, CloudError, select_store
from .package import InvalidPackage
from .store import LocalStore
from .verification import JobError


def parse(argv):
    argv = sys.argv[1:] if argv is None else argv
    parser = argparse.ArgumentParser(prog="st")
    subs = parser.add_subparsers(dest="command", required=True)
    for extension in entry_points(group="speedthinking.commands"):
        command = subs.add_parser(extension.name)
        if argv and argv[0] == extension.name:
            extension.load()(command)
    for name in ("list", "inspect", "pull", "replay", "verify"):
        cmd = subs.add_parser(name)
        cmd.add_argument("--store", help="explicit local archive directory")
        cmd.add_argument("--local", action="store_true", help="use the local store (default)")
        cmd.add_argument("--json", action="store_true")
        if name == "list":
            cmd.add_argument("--limit", type=int, default=50)
        else:
            cmd.add_argument("incident")
        if name in ("inspect", "replay"):
            cmd.add_argument("--scope", choices=["trigger", "interval"], default="trigger")
        if name in ("replay", "verify"):
            cmd.add_argument("--app", required=True)
            cmd.add_argument("--source", type=Path, default=Path.cwd())
            cmd.add_argument("--sandbox", action="store_true")
        if name == "verify":
            cmd.add_argument("--assert", dest="check", help="required trusted module:attr")
            cmd.add_argument("--checks", type=Path, default=Path.cwd())
    return parser.parse_args(argv)


def run(opts):
    local = opts.local or opts.store is not None
    opts.store = opts.store or os.getenv("ST_SPOOL_DIR")
    if not opts.store:
        provider = next(iter(entry_points(group="speedthinking.workspace", name="local")), None)
        opts.store = provider.load()().spool if provider else "st_spool"
    store = select_store(opts.store, local=local)
    if opts.command == "list":
        if isinstance(store, AwsStore):
            return list(store.rows(opts.limit)), 0
        rows = []
        for name in store.list_ids(opts.limit):
            try:
                pkg = store.inspect(name)
                rows.append(dict(incident=name, exception=pkg.failure.exc_type, signature=pkg.failure.signature))
            except (OSError, ValueError):
                rows.append(dict(incident=name, status="Incomplete"))
        return rows, 0
    if opts.command == "pull":
        folder = Path("incidents")
        folder.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=folder) as tmp:
            path = store.fetch(opts.incident, Path(tmp))
            LocalStore(tmp).inspect(opts.incident)
            with (folder / path.name).open("xb") as output:
                output.write(path.read_bytes())
        return {"archive": path.name}, 0
    if opts.command == "inspect":
        pkg = store.inspect(opts.incident, opts.scope)
        return dict(incident=opts.incident, signature=pkg.failure.signature, coverage=pkg.coverage,
                    events_sha256=pkg.events_sha256, requests=[
                        dict(req=s.record.req, phase=s.record.phase,
                             operations=[f"{e.kind}.{e.op}" for e in s.record.events]) for s in pkg.steps]), 0
    if opts.command == "verify" and not opts.check:
        raise JobError("verify requires --assert")
    check = Entry(opts.checks, opts.check) if opts.command == "verify" else None
    result = asyncio.run(launch(store, opts.incident, Entry(opts.source, opts.app), check=check,
                                sandbox=opts.sandbox, scope=getattr(opts, "scope", "trigger")))
    return result.model_dump(), result.exit_code


def main(argv=None):
    opts = parse(argv)
    if hasattr(opts, "extension"):
        return opts.extension(opts)
    try:
        data, code = run(opts)
    except InvalidPackage as exc:
        data, code = {"verdict": "Incomplete", "code": exc.code}, 2
    except (ValueError, OSError, JobError) as exc:
        data, code = {"code": "JOB_ERROR", "reason": str(exc) if isinstance(exc, (JobError, CloudError))
                      else "invalid input or unavailable resource"}, 3
    if not opts.json and isinstance(data, dict) and "report" in data:
        r = data["report"]
        print(f'{data["incident"]}  archive={data["archive_sha256"]}  source={data["source_sha256"]}')
        for row in r["requests"]:
            print(row["req"], row["phase"], row["observed_exception"] or row["observed_status"],
                  row["consumed_events"], "calls")
        print("ISOLATION:", r["isolation"], "connect:", r["connect_attempts"], "db:", r["db_attempts"])
        for item in r["checks"]:
            print("PASS" if item["passed"] else "FAIL", item["name"])
        if r["code"]:
            print(r["code"], r["reason"])
        print("VERDICT:", r["verdict"])
    else:
        print(json.dumps(data, indent=None if opts.json else 2))
    return code


if __name__ == "__main__":
    sys.exit(main())
