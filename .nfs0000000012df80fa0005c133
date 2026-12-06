# -*- coding: utf-8 -*-
"""自愈式数据管道算子包（规则版，纯标准库零依赖）。

来源归属：算子化自体系自有白皮书《自愈式数据管道 · 大规模公开数据采集的治理方法》V1.0
（2026-11-14，https://www.huodouai.com/whitepaper/self-healing-data-pipeline.html）。
核心主张：采集的护城河不在「采到」，而在「采得干净、错得起、能自愈」。

诚实边界：混乱分类与判例匹配均为规则版，非模型级语义判断；
多源融合/巡逻调度/配额探针为第二圈接口占位，不伪造能力；
实际采集执行器、存储引擎与服务化面板属第三圈，不在包内。

九项算子（第一圈）：
  1 ChaosClassifier   混乱四分类器（身份/位置/重复/时效，输出分类依据）
  2 IdempotentQueue   增量幂等队列（幂等键去重，重跑不重做；SQLite）
  3 BackoffGate       退让式限流三态机（预防节流/熔断退回/恢复补采，状态可持久化）
  4 QualityGates      质量三闸（降置信挂待核/属地硬拒绝留痕/双源核实否定性动作）
  5 PrecedentLedger   判例账本（追加式只增不覆盖，按特征匹配；SQLite）
  6 DimensionCheckup  分维体检（时间/空间/标识/可达四维独立出数，第三方可重算）
  7 RetrievalExam     质量出口检索考试（全拼/缩写/关键词，不出数即不合格）
  8 AuditLog          入库留痕（动作全日志：时间＋依据；SQLite）
  9 ComplianceTags    合规分层标记（公开可采/授权可展，字段级分层）
"""

import argparse
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone

__version__ = "0.1.0"


def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def content_hash(text):
    """内容指纹：sha256 前 16 位，用于重复冗余判定。"""
    import hashlib
    return hashlib.sha256((text or "").encode("utf-8")).hexdigest()[:16]


def _connect(path):
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    return conn


# ---------------------------------------------------------------- 算子 1


class ChaosClassifier:
    """混乱四分类器：身份混乱/位置漂移/重复冗余/时效腐烂，先分类再治理。"""

    TYPES = ("身份混乱", "位置漂移", "重复冗余", "时效腐烂")

    def __init__(self, ttl_days=30):
        self.ttl_days = ttl_days

    def classify(self, record, known_hashes=None, baseline=None, now_ts=None):
        """规则版打标，返回 [{"type","reason"}]；四类可并存，互不遮蔽。

        record: {"id","url","content","updated_at"(ISO 或 epoch)}
        known_hashes: 已见内容哈希集合（判重复冗余）；None 表示不做该检查
        baseline: {id: url} 基线（判位置漂移）；None 表示不做该检查
        """
        out = []
        rid = record.get("id")
        if rid is None or not str(rid).strip() or str(rid) != str(rid).strip():
            out.append({"type": "身份混乱", "reason": "id 缺失、空白或含首尾空白"})
        url = record.get("url")
        if baseline is not None and rid is not None and str(rid) in baseline:
            if baseline[str(rid)] != url:
                out.append({"type": "位置漂移", "reason": "url 与基线不一致"})
        if known_hashes is not None:
            h = content_hash(record.get("content"))
            if h in known_hashes:
                out.append({"type": "重复冗余", "reason": "内容哈希已存在（%s）" % h})
        ts = self._parse_ts(record.get("updated_at"))
        if ts is None:
            out.append({"type": "时效腐烂", "reason": "updated_at 缺失或不可解析"})
        else:
            now = now_ts if now_ts is not None else time.time()
            if now - ts > self.ttl_days * 86400:
                out.append({"type": "时效腐烂",
                            "reason": "超过 %d 天未更新" % self.ttl_days})
        return out

    @staticmethod
    def _parse_ts(v):
        if v is None:
            return None
        if isinstance(v, (int, float)):
            return float(v)
        try:
            return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None


# ---------------------------------------------------------------- 算子 2


class IdempotentQueue:
    """增量幂等队列：幂等键去重、任务清单展开、重跑不重做（SQLite）。"""

    def __init__(self, path):
        self.conn = _connect(path)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS tasks ("
            "task_id TEXT PRIMARY KEY, payload TEXT, state TEXT NOT NULL DEFAULT 'pending',"
            "enqueued_at TEXT NOT NULL, done_at TEXT)")
        self.conn.commit()

    def push(self, task_id, payload=None):
        """幂等入队：重复 task_id 返回 duplicate，不重做。"""
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO tasks (task_id, payload, enqueued_at) VALUES (?,?,?)",
            (str(task_id), json.dumps(payload, ensure_ascii=False) if payload is not None else None, _now_iso()))
        self.conn.commit()
        return "queued" if cur.rowcount else "duplicate"

    def push_batch(self, task_ids):
        """清单展开：返回 {queued: n, duplicate: n}。"""
        stat = {"queued": 0, "duplicate": 0}
        for t in task_ids:
            stat[self.push(t)] += 1
        return stat

    def pending(self, limit=100):
        cur = self.conn.execute(
            "SELECT task_id, payload FROM tasks WHERE state='pending' ORDER BY rowid LIMIT ?",
            (limit,))
        return [(r[0], json.loads(r[1]) if r[1] else None) for r in cur.fetchall()]

    def complete(self, task_id):
        self.conn.execute(
            "UPDATE tasks SET state='done', done_at=? WHERE task_id=?",
            (_now_iso(), str(task_id)))
        self.conn.commit()

    def requeue_all(self):
        """熔断整波退回：所有未完成任务保持/回到 pending。"""
        self.conn.execute("UPDATE tasks SET state='pending' WHERE state!='done'")
        self.conn.commit()
        return self.conn.execute("SELECT COUNT(*) FROM tasks WHERE state='pending'").fetchone()[0]

    def stats(self):
        cur = self.conn.execute(
            "SELECT state, COUNT(*) FROM tasks GROUP BY state")
        return dict(cur.fetchall())


# ---------------------------------------------------------------- 算子 3


class BackoffGate:
    """退让式限流三态机：normal →（限流信号）→ fused →（窗口重置）→ normal。

    预防层：按配额反推节奏（safety 系数，不用满）；
    熔断层：限流信号即整波退回待采队列（配合 IdempotentQueue.requeue_all）；
    恢复层：窗口重置后按幂等队列无损补采。
    状态可持久化（persist_path），重启不丢熔断状态。
    """

    def __init__(self, quota, window_seconds, safety=0.8, persist_path=None):
        if not 0 < safety <= 1:
            raise ValueError("safety 须在 (0,1]")
        self.quota = int(quota)
        self.window = float(window_seconds)
        self.safety = safety
        self.persist_path = persist_path
        self.state = "normal"
        self.window_start = time.time()
        self.used = 0
        self.events = []
        if persist_path and os.path.exists(persist_path):
            with open(persist_path, "r", encoding="utf-8") as f:
                st = json.load(f)
            self.state, self.window_start, self.used = st["state"], st["window_start"], st["used"]

    def allow(self, now=None):
        """预防层：窗口内用量未达 safety×配额才放行，不用满。"""
        self.tick(now)
        if self.state != "normal":
            return False
        if self.used + 1 > self.quota * self.safety:
            return False
        self.used += 1
        self._save()
        return True

    def fuse(self, reason=""):
        """熔断层：限流信号触发，整波退回。"""
        self.state = "fused"
        self.events.append({"at": _now_iso(), "event": "fuse", "reason": reason})
        self._save()

    def tick(self, now=None):
        """窗口推进：窗口重置后 fused 自动恢复 normal（恢复层）。"""
        now = now if now is not None else time.time()
        if now - self.window_start >= self.window:
            self.window_start = now
            self.used = 0
            if self.state == "fused":
                self.state = "normal"
                self.events.append({"at": _now_iso(), "event": "recover"})
        return self.state

    def _save(self):
        if self.persist_path:
            with open(self.persist_path, "w", encoding="utf-8") as f:
                json.dump({"state": self.state, "window_start": self.window_start,
                           "used": self.used}, f)


# ---------------------------------------------------------------- 算子 4


class QualityGates:
    """质量三闸：模糊降置信（只降不拒）／属地校验（唯一硬拒绝）／双源核实。"""

    def __init__(self, audit=None):
        self.audit = audit  # 可选 AuditLog，拒绝/挂起自动留痕

    def confidence_gate(self, confidence, threshold=0.6):
        """模糊降置信：低于阈值只降不拒，挂「待核」。"""
        conf = float(confidence)
        if conf >= threshold:
            return {"action": "放行", "status": "正常", "confidence": conf}
        return {"action": "降置信", "status": "待核", "confidence": conf}

    def jurisdiction_gate(self, region, allowed_regions):
        """属地校验：唯一硬拒绝闸，拒绝必留痕。"""
        ok = region in set(allowed_regions or [])
        if not ok and self.audit:
            self.audit.log("属地硬拒绝", str(region), "不在允许属地清单内")
        return {"action": "放行" if ok else "拒绝", "region": region}

    def dual_source_gate(self, sources):
        """双源核实：否定性动作（如判定消失）须两独立来源；不足则挂起不猜。

        sources: 来源标识列表；同源去重后须 ≥2。
        """
        uniq = set(sources or [])
        if len(uniq) >= 2:
            return {"action": "允许否定", "sources": sorted(uniq)}
        if self.audit:
            self.audit.log("双源挂起", ",".join(sorted(uniq)), "否定性动作双源不足")
        return {"action": "挂起", "reason": "双源不足（消失比存在更难认定）"}


# ---------------------------------------------------------------- 算子 5


class PrecedentLedger:
    """判例账本：裁决追加式登记、按特征匹配历史判例、只增不覆盖（SQLite）。"""

    def __init__(self, path):
        self.conn = _connect(path)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS precedents ("
            "pid INTEGER PRIMARY KEY AUTOINCREMENT, feature TEXT NOT NULL,"
            "verdict TEXT NOT NULL, basis TEXT, created_at TEXT NOT NULL)")
        self.conn.commit()

    @staticmethod
    def norm(feature):
        return re.sub(r"\s+", "", str(feature)).lower()

    def record(self, feature, verdict, basis=""):
        """登记判例；同特征可追加新判例，绝不覆盖旧判例。"""
        cur = self.conn.execute(
            "INSERT INTO precedents (feature, verdict, basis, created_at) VALUES (?,?,?,?)",
            (self.norm(feature), verdict, basis, _now_iso()))
        self.conn.commit()
        return cur.lastrowid

    def match(self, feature):
        """按特征取历史判例（追加序），供同类纠纷低成本复用。"""
        cur = self.conn.execute(
            "SELECT pid, feature, verdict, basis, created_at FROM precedents"
            " WHERE feature=? ORDER BY pid", (self.norm(feature),))
        return [{"pid": r[0], "feature": r[1], "verdict": r[2],
                 "basis": r[3], "created_at": r[4]} for r in cur.fetchall()]

    def count(self):
        return self.conn.execute("SELECT COUNT(*) FROM precedents").fetchone()[0]


# ---------------------------------------------------------------- 算子 6


class DimensionCheckup:
    """分维体检：时间/空间/标识/可达四维单独出数，结论可被第三方重算。"""

    DIMENSIONS = ("时间", "空间", "标识", "可达")

    def check(self, record, seen_ids=None):
        """单条四维体检；seen_ids 为本批已见 id 集合（判标识唯一性）。"""
        rid = record.get("id")
        return {
            "时间": {"ok": self._parse_ts(record.get("updated_at")) is not None,
                    "value": record.get("updated_at")},
            "空间": {"ok": bool(str(record.get("url") or "").strip()),
                    "value": record.get("url")},
            "标识": {"ok": bool(rid) and (seen_ids is None or str(rid) not in seen_ids),
                    "value": rid},
            "可达": {"ok": record.get("reachable") is True,
                    "value": record.get("reachable")},
        }

    def score(self, records):
        """批量出数：每维独立通过率，四维不合并、不互相掩盖。"""
        seen = set()
        tally = {d: {"pass": 0, "total": 0} for d in self.DIMENSIONS}
        for rec in records:
            res = self.check(rec, seen_ids=seen)
            if rec.get("id") is not None:
                seen.add(str(rec["id"]))
            for d in self.DIMENSIONS:
                tally[d]["total"] += 1
                if res[d]["ok"]:
                    tally[d]["pass"] += 1
        return {d: round(t["pass"] / t["total"], 4) if t["total"] else None
                for d, t in tally.items()}

    @staticmethod
    def _parse_ts(v):
        if isinstance(v, (int, float)):
            return float(v)
        try:
            return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
        except (ValueError, TypeError):
            return None


# ---------------------------------------------------------------- 算子 7


class RetrievalExam:
    """质量出口检索考试：全拼/缩写/关键词命中检查，不出数即不合格。"""

    KINDS = ("全拼", "缩写", "关键词")

    def run(self, corpus, queries):
        """corpus: {doc_id: text}；queries: [{"query","expect","kind"}]。

        expect: 期望命中的 doc_id 列表；命中判定为规则版字面匹配。
        任一查询零命中即整体不合格（不出数即不合格）。
        """
        results, passed = [], True
        for q in queries:
            hits = [did for did, text in corpus.items()
                    if self._match(q["query"], text, q.get("kind", "关键词"))]
            ok = bool(set(hits) & set(q.get("expect", [])))
            if not ok:
                passed = False
            results.append({"query": q["query"], "kind": q.get("kind", "关键词"),
                            "hits": hits, "pass": ok})
        return {"passed": passed, "results": results}

    @staticmethod
    def _match(query, text, kind):
        if kind == "全拼":
            return query.lower() in (text or "").lower()
        if kind == "缩写":
            # 缩写按词首字母拼接匹配（规则版）：如 "kg" ↔ "Knowledge Graph"
            words = re.findall(r"[A-Za-z][A-Za-z0-9]*", text or "")
            abbr = "".join(w[0].lower() for w in words)
            return query.lower() in abbr
        # 关键词：全部子词命中即算
        return all(k.lower() in (text or "").lower() for k in query.split())


# ---------------------------------------------------------------- 算子 8


class AuditLog:
    """入库留痕：动作全日志（时间＋依据），SQLite 追加式。"""

    def __init__(self, path):
        self.conn = _connect(path)
        self.conn.execute(
            "CREATE TABLE IF NOT EXISTS audit ("
            "aid INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,"
            "actor TEXT NOT NULL DEFAULT 'system', action TEXT NOT NULL,"
            "target TEXT, basis TEXT)")
        self.conn.commit()

    def log(self, action, target=None, basis="", actor="system"):
        cur = self.conn.execute(
            "INSERT INTO audit (ts, actor, action, target, basis) VALUES (?,?,?,?,?)",
            (_now_iso(), actor, action, target, basis))
        self.conn.commit()
        return cur.lastrowid

    def by_target(self, target):
        cur = self.conn.execute(
            "SELECT ts, actor, action, basis FROM audit WHERE target=? ORDER BY aid",
            (target,))
        return [{"ts": r[0], "actor": r[1], "action": r[2], "basis": r[3]}
                for r in cur.fetchall()]

    def tail(self, n=10):
        cur = self.conn.execute(
            "SELECT ts, actor, action, target, basis FROM audit ORDER BY aid DESC LIMIT ?",
            (n,))
        return [{"ts": r[0], "actor": r[1], "action": r[2], "target": r[3],
                 "basis": r[4]} for r in cur.fetchall()]


# ---------------------------------------------------------------- 算子 9


class ComplianceTags:
    """合规即设计：「公开可采」与「授权可展」入库即分层，字段级标记。"""

    PUBLIC = "公开可采"
    AUTHORIZED = "授权可展"
    LEVELS = (PUBLIC, AUTHORIZED)

    def tag(self, record, field_rules):
        """field_rules: {字段名: 层级}；未标注字段默认公开可采。"""
        for lvl in field_rules.values():
            if lvl not in self.LEVELS:
                raise ValueError("未知合规层级: %s" % lvl)
        out = dict(record)
        out["_compliance"] = {f: field_rules.get(f, self.PUBLIC)
                              for f in record if not f.startswith("_")}
        return out

    def filter_export(self, record, authorized=False):
        """导出过滤：未授权场景剥离「授权可展」字段（凭证隔离）。"""
        comp = record.get("_compliance", {})
        out = {}
        for k, v in record.items():
            if k.startswith("_"):
                continue
            if comp.get(k, self.PUBLIC) == self.AUTHORIZED and not authorized:
                continue
            out[k] = v
        return out


# ---------------------------------------------------------------- 第二圈占位


class MultiSourceFusion:
    """第二圈占位：多源交叉置信融合（外部数据源适配器接口），未实现不伪造。"""

    def fuse(self, *args, **kwargs):
        raise NotImplementedError("第二圈占位：多源交叉置信融合未实现")


class PatrolScheduler:
    """第二圈占位：自动巡逻回访调度（周期触发接口），未实现不伪造。"""

    def schedule(self, *args, **kwargs):
        raise NotImplementedError("第二圈占位：巡逻回访调度未实现")


class QuotaProbe:
    """第二圈占位：外部服务配额实时探测（探针接口），未实现不伪造。"""

    def probe(self, *args, **kwargs):
        raise NotImplementedError("第二圈占位：配额实时探测未实现")


# ---------------------------------------------------------------- selftest


def selftest():
    """内置自检：九算子主路径＋边界，全绿返回 True。"""
    import tempfile
    results = []

    def check(name, cond):
        results.append((name, bool(cond)))

    # 1 混乱四分类
    cf = ChaosClassifier(ttl_days=30)
    now = time.time()
    r = cf.classify({"id": "a1", "url": "http://x/1", "content": "内容甲",
                     "updated_at": "2026-12-01T00:00:00Z"}, known_hashes=set(),
                    baseline={"a1": "http://x/1"}, now_ts=now)
    check("分类_干净无标", r == [])
    r = cf.classify({"id": "a1 ", "url": "http://x/2", "content": "内容甲",
                     "updated_at": "1999-01-01T00:00:00Z"},
                    known_hashes={content_hash("内容甲")},
                    baseline={"a1 ": "http://x/1"}, now_ts=now)
    types = {x["type"] for x in r}
    check("分类_四类齐发", types == {"身份混乱", "位置漂移", "重复冗余", "时效腐烂"})
    check("分类_依据可读", all(x["reason"] for x in r))

    with tempfile.TemporaryDirectory() as td:
        db = os.path.join(td, "pipe.db")
        # 2 幂等队列
        q = IdempotentQueue(db)
        check("队列_首入", q.push("t1") == "queued")
        check("队列_重跑不重做", q.push("t1") == "duplicate")
        check("队列_清单展开", q.push_batch(["t2", "t3", "t1"]) ==
              {"queued": 2, "duplicate": 1})
        q.complete("t1")
        check("队列_完成出队", all(t != "t1" for t, _ in q.pending()))
        check("队列_熔断退回", q.requeue_all() == 2 and q.stats()["pending"] == 2)

        # 3 退让式限流三态机
        gate = BackoffGate(quota=10, window_seconds=3600, safety=0.8)
        allowed = sum(gate.allow() for _ in range(20))
        check("限流_预防不用满", allowed == 8 and gate.state == "normal")
        gate.fuse("429")
        check("限流_熔断拒行", gate.allow() is False and gate.state == "fused")
        check("限流_窗口重置恢复",
              gate.tick(now=time.time() + 3601) == "normal" and gate.allow())
        gate2 = BackoffGate(quota=10, window_seconds=3600,
                            persist_path=os.path.join(td, "gate.json"))
        gate2.fuse("持久化测试")
        gate3 = BackoffGate(quota=10, window_seconds=3600,
                            persist_path=os.path.join(td, "gate.json"))
        check("限流_状态持久化", gate3.state == "fused")

        # 4 质量三闸
        audit = AuditLog(db)
        g = QualityGates(audit=audit)
        check("三闸_降置信挂待核", g.confidence_gate(0.4) ==
              {"action": "降置信", "status": "待核", "confidence": 0.4})
        check("三闸_达标放行", g.confidence_gate(0.9)["action"] == "放行")
        check("三闸_属地硬拒绝", g.jurisdiction_gate("海外X", ["境内A", "境内B"])
              ["action"] == "拒绝")
        check("三闸_拒绝留痕", len(audit.by_target("海外X")) == 1)
        check("三闸_双源允许否定", g.dual_source_gate(["s1", "s2", "s1"])
              ["action"] == "允许否定")
        check("三闸_单源挂起不猜", g.dual_source_gate(["s1"])["action"] == "挂起")

        # 5 判例账本
        led = PrecedentLedger(db)
        led.record("站点A 重复抓取", "限速处理", "判例2026-001")
        led.record("站点A 重复抓取", "限速处理", "判例2026-002")  # 追加不覆盖
        led.record("站点A 重复抓取 ", "查不清", "证据不足")  # 归一后同特征
        m = led.match("站点A重复抓取")
        check("判例_追加只增", len(m) == 3 and m[0]["pid"] < m[1]["pid"])
        check("判例_特征归一", m[2]["verdict"] == "查不清")
        check("判例_查不清与确认错并存",
              {x["verdict"] for x in m} == {"限速处理", "查不清"})

        # 6 分维体检
        ck = DimensionCheckup()
        recs = [{"id": "r1", "url": "http://a", "updated_at": "2026-12-01T00:00:00Z",
                 "reachable": True},
                {"id": "r2", "url": "", "updated_at": None, "reachable": False}]
        s = ck.score(recs)
        check("体检_四维独立出数", set(s) == {"时间", "空间", "标识", "可达"})
        check("体检_数值可复算", s["时间"] == 0.5 and s["空间"] == 0.5
              and s["可达"] == 0.5 and s["标识"] == 1.0)
        dup = ck.check({"id": "r1", "url": "http://b", "reachable": True},
                       seen_ids={"r1"})
        check("体检_标识重复即败", dup["标识"]["ok"] is False)

        # 7 检索考试
        exam = RetrievalExam()
        corpus = {"d1": "Knowledge Graph 构建实录", "d2": "检索增强生成治理"}
        r = exam.run(corpus, [
            {"query": "knowledge graph", "expect": ["d1"], "kind": "全拼"},
            {"query": "kg", "expect": ["d1"], "kind": "缩写"},
            {"query": "检索 治理", "expect": ["d2"], "kind": "关键词"}])
        check("考试_三类全过", r["passed"])
        r = exam.run(corpus, [{"query": "不存在的词", "expect": ["d1"],
                               "kind": "关键词"}])
        check("考试_不出数不合格", not r["passed"])

        # 8 入库留痕
        aid = audit.log("入库", "rec-9", "三闸全过")
        check("留痕_时间依据齐备", all(k in audit.tail(1)[0]
              for k in ("ts", "action", "basis")))

        # 9 合规分层
        c = ComplianceTags()
        tagged = c.tag({"name": "公开标题", "avatar": "头像URL", "extra": "x"},
                       {"avatar": ComplianceTags.AUTHORIZED})
        check("合规_字段级分层", tagged["_compliance"]["avatar"] == "授权可展"
              and tagged["_compliance"]["name"] == "公开可采")
        check("合规_未授权剥离", "avatar" not in c.filter_export(tagged))
        check("合规_授权可见", "avatar" in c.filter_export(tagged, authorized=True))
        try:
            c.tag({"x": 1}, {"x": "机密"})
            check("合规_未知层报错", False)
        except ValueError:
            check("合规_未知层报错", True)

    # 第二圈占位：如实报未实现
    for cls, name in ((MultiSourceFusion, "占位_多源融合"),
                      (PatrolScheduler, "占位_巡逻调度"),
                      (QuotaProbe, "占位_配额探针")):
        try:
            cls().fuse() if cls is MultiSourceFusion else cls().schedule() \
                if cls is PatrolScheduler else cls().probe()
            check(name, False)
        except NotImplementedError:
            check(name, True)

    failed = [n for n, ok in results if not ok]
    print("selftest: total=%d failed=%d" % (len(results), len(failed)))
    for n in failed:
        print("  FAIL:", n)
    return not failed


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help"):
        print("usage: self-healing-pipeline selftest | version")
        return 0
    if argv[0] == "selftest":
        return 0 if selftest() else 1
    if argv[0] == "version":
        print(__version__)
        return 0
    print("unknown command:", argv[0])
    return 2


if __name__ == "__main__":
    sys.exit(main())
