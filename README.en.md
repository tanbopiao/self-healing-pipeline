# self-healing-pipeline (自愈式数据管道算子包)

[中文](README.md) | English

Self-healing data pipeline governance operators: the transferable parts of the whitepaper "Self-Healing Data Pipelines · Governance Methods for Large-Scale Public Data Collection", consolidated into a pure-stdlib single file.

**Official release page**: <https://www.huodouai.com/whitepaper/self-healing-data-pipeline.html>

> Naming note: this package is about **data-collection pipeline governance** (mess classification / idempotent queues / quality gates / precedent ledger). It is a different domain from the same author's `nuwa-selfhealing` (Nüwa · dual-engine **graph-topology repair**) — don't confuse them.

Core claim: the moat of data collection lies not in "having collected", but in "collecting cleanly, failing safely, and healing itself".

## Installation

```bash
pip install self-healing-pipeline
```

Zero third-party dependencies — a pure-stdlib single file (`self_healing_pipeline.py`, ~560 lines).

## The 9 First-Circle Operators

| # | Operator | Description |
|---|------|------|
| 1 | ChaosClassifier | Four-class mess classifier: identity confusion / position drift / duplication-redundancy / staleness rot, with classification rationale in the output |
| 2 | IdempotentQueue | Incremental idempotent queue: idempotency-key dedup, manifest expansion, re-runs never redo work (SQLite) |
| 3 | BackoffGate | Backoff-based rate-limiting three-state machine: preventive throttling (never use the full quota) / circuit-break returns the whole wave / window-reset recovery; state is persistable |
| 4 | QualityGates | Three quality gates: fuzz lowers confidence and parks for review (downgrade only, never reject) / jurisdiction check hard-rejects with an audit trail / dual-source verification for negative actions |
| 5 | PrecedentLedger | Precedent ledger: append-only registration of rulings, normalized feature matching, add-only never overwrite (SQLite) |
| 6 | DimensionCheckup | Per-dimension checkup: time / space / identity / reachability, four dimensions with independent figures recomputable by third parties |
| 7 | RetrievalExam | Quality-exit retrieval exam: full-name / abbreviation / keyword hit checks; if it can't be retrieved, it fails |
| 8 | AuditLog | Ingestion audit trail: full action logging (time + basis), append-only on SQLite |
| 9 | ComplianceTags | Compliance tiering tags: field-level "publicly collectible / authorized display only" tiers; unauthorized fields are stripped automatically on export |

## Usage

```bash
self-healing-pipeline selftest   # 34 built-in cases
self-healing-pipeline version
```

Python API:

```python
from self_healing_pipeline import (
    ChaosClassifier, IdempotentQueue, BackoffGate, QualityGates,
    PrecedentLedger, DimensionCheckup, RetrievalExam, AuditLog, ComplianceTags)

# Four-class mess classification: classify first, govern later
flags = ChaosClassifier(ttl_days=30).classify(
    {"id": "a1", "url": "http://x/1", "content": "正文",
     "updated_at": "2026-12-01T00:00:00Z"})

# Idempotent queue: re-runs never redo work
q = IdempotentQueue("pipeline.db")
q.push("task-001")            # queued / duplicate
q.requeue_all()               # circuit-break returns the whole wave

# Backoff rate limiting: preventively stay under quota, circuit-break on throttle signals, auto-recover on window reset
gate = BackoffGate(quota=100, window_seconds=3600, safety=0.8)
if gate.allow():
    fetch()

# Three quality gates
g = QualityGates()
g.confidence_gate(0.4)                     # lowers confidence and parks as "pending review" — downgrade only, never reject
g.jurisdiction_gate("海外X", ["境内A"])     # jurisdiction hard reject (the only hard-reject gate)
g.dual_source_gate(["s1"])                 # insufficient dual sources for a negative action → park, never guess

# Precedent ledger: add-only never overwrite, correction cost decreases over time
led = PrecedentLedger("pipeline.db")
led.record("站点A 重复抓取", "限速处理", "判例2026-001")
led.match("站点A重复抓取")

# Per-dimension checkup: four dimensions with independent figures
DimensionCheckup().score(records)   # {"时间":…, "空间":…, "标识":…, "可达":…}
```

(Sample string arguments above — record contents, site names, and precedent IDs — are given in Chinese in the original; substitute your own.)

## Honest Boundaries

- Mess classification, abbreviation matching, and precedent feature matching are all rule-based versions, not model-level semantic judgment.
- The second circle is interface placeholders that honestly raise `NotImplementedError`: multi-source cross-confidence fusion (`MultiSourceFusion`), automatic patrol revisit scheduling (`PatrolScheduler`), and real-time external service quota probing (`QuotaProbe`).
- The third circle stays out of the package: actual collection executors (crawlers/API clients), storage engines and service dashboards, and scheduling cron.
- "Absence is harder to establish than presence": negative actions require dual-source verification; single-source findings are always parked.

## Self-Test

```bash
self-healing-pipeline selftest            # 34 built-in cases
python -m unittest discover tests         # 23 unit-test cases
```

## License

Apache-2.0

<!-- PORTAL:START (auto portal links, do not remove) -->

---

<p align="center">🧩 <a href="https://www.modelscope.cn/profile/zongyuanroot">ModelScope Works Page</a></p>
<!-- PORTAL:END -->
