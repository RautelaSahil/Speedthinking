import orjson

from speedthinking.config import STConfig
from speedthinking.events import Event, RequestRecord
from speedthinking.ring import Entry, LossLedger, Retention, RingBuffer


def test_traffic_and_accounting():
    cfg = STConfig()
    budget = Retention(cfg.retention_bytes, 0)
    ring = RingBuffer(cfg, budget)
    event = Event(seq=0, req="a", ord=0, kind="request", op="GET", t_ns=1, fp="0"*16,
                  args={"body": "x"*8192})
    for i in range(12800):
        r = RequestRecord(req=str(i), started_ns=1, ended_ns=2, events=[event], approx_bytes=8448)
        entry = Entry.capture(r, None, i/1000)
        ring.append(entry)
        assert ring.bytes <= 16 << 20
    assert abs(entry.size / len(orjson.dumps(r.model_dump())) - 1) < 0.2
    assert ring.loss.since(0)["evicted"]
    assert len(ring.items) < 12800
    held = ring.items[0]
    before = budget.used
    assert budget.acquire(held) and budget.used == before + 64
    ring.clear()
    assert budget.used == held.size + 64
    budget.release(held)
    assert not budget.refs and budget.used == 0


def test_expiry_and_loss_boundaries():
    budget = Retention(10000, 0)
    ring = RingBuffer(STConfig(ring_bytes=1000), budget)
    r = RequestRecord(req="r", started_ns=1, ended_ns=2)
    ring.append(Entry.capture(r, None, 1))
    ring.append(Entry.capture(r.model_copy(update={"approx_bytes": 2000}), None, 2))
    assert len(ring.snapshot(31)) == 1
    assert not ring.snapshot(31.001)
    assert not budget.refs
    ledger = LossLedger(2)
    for t in (1, 3, 2):
        ledger.add(t, "admission")
    assert ledger.since(1)["unknown_overflow"]
    assert ledger.since(2) == {"admission": 2}
    assert not ledger.since(4)
