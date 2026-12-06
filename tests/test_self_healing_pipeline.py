#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""self-healing-pipeline 自检：覆盖 9 项第一圈算子＋第二圈占位＋边界用例。"""
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from self_healing_pipeline import (  # noqa: E402
    AuditLog, BackoffGate, ChaosClassifier, ComplianceTags,
    DimensionCheckup, IdempotentQueue, MultiSourceFusion, PatrolScheduler,
    PrecedentLedger, QualityGates, QuotaProbe, RetrievalExam, content_hash)


class TestChaosClassifier(unittest.TestCase):
    def setUp(self):
        self.cf = ChaosClassifier(ttl_days=30)
        self.now = time.time()

    def test_01_clean_record_no_flags(self):
        r = self.cf.classify({"id": "a1", "url": "http://x/1", "content": "甲",
                              "updated_at": "2026-12-01T00:00:00Z"},
                             known_hashes=set(), baseline={"a1": "http://x/1"},
                             now_ts=self.now)
        self.assertEqual(r, [])

    def test_02_all_four_chaos_types(self):
        r = self.cf.classify(
            {"id": "a1 ", "url": "http://x/2", "content": "甲",
             "updated_at": "1999-01-01T00:00:00Z"},
            known_hashes={content_hash("甲")}, baseline={"a1 ": "http://x/1"},
            now_ts=self.now)
        self.assertEqual({x["type"] for x in r},
                         {"身份混乱", "位置漂移", "重复冗余", "时效腐烂"})

    def test_03_reasons_always_present(self):
        r = self.cf.classify({"id": None, "content": "x"})
        self.assertTrue(r)
        for item in r:
            self.assertTrue(item["reason"])

    def test_04_epoch_timestamp_accepted(self):
        r = self.cf.classify({"id": "a", "updated_at": self.now - 100},
                             now_ts=self.now)
        self.assertEqual(r, [])


class TestIdempotentQueue(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.q = IdempotentQueue(os.path.join(self.td.name, "q.db"))

    def tearDown(self):
        self.td.cleanup()

    def test_05_push_and_duplicate(self):
        self.assertEqual(self.q.push("t1"), "queued")
        self.assertEqual(self.q.push("t1"), "duplicate")

    def test_06_batch_expand(self):
        self.assertEqual(self.q.push_batch(["a", "b", "a"]),
                         {"queued": 2, "duplicate": 1})

    def test_07_complete_and_pending(self):
        self.q.push("t1")
        self.q.complete("t1")
        self.assertEqual(self.q.pending(), [])
        self.assertEqual(self.q.stats(), {"done": 1})

    def test_08_requeue_all(self):
        self.q.push_batch(["a", "b"])
        self.q.complete("a")
        self.assertEqual(self.q.requeue_all(), 1)  # done 不回退，仅退回未完成


class TestBackoffGate(unittest.TestCase):
    def test_09_preventive_throttle_not_full(self):
        gate = BackoffGate(quota=10, window_seconds=3600, safety=0.8)
        allowed = sum(gate.allow() for _ in range(20))
        self.assertEqual(allowed, 8)
        self.assertEqual(gate.state, "normal")

    def test_10_fuse_blocks_and_recovers(self):
        gate = BackoffGate(quota=10, window_seconds=3600)
        gate.fuse("429")
        self.assertFalse(gate.allow())
        self.assertEqual(gate.tick(now=time.time() + 3601), "normal")
        self.assertTrue(gate.allow())

    def test_11_state_persisted(self):
        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "g.json")
            BackoffGate(10, 3600, persist_path=p).fuse("x")
            g2 = BackoffGate(10, 3600, persist_path=p)
            self.assertEqual(g2.state, "fused")

    def test_12_invalid_safety_rejected(self):
        with self.assertRaises(ValueError):
            BackoffGate(10, 3600, safety=1.5)


class TestQualityGates(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.audit = AuditLog(os.path.join(self.td.name, "a.db"))
        self.g = QualityGates(audit=self.audit)

    def tearDown(self):
        self.td.cleanup()

    def test_13_confidence_downgrade_pending(self):
        self.assertEqual(self.g.confidence_gate(0.4),
                         {"action": "降置信", "status": "待核", "confidence": 0.4})
        self.assertEqual(self.g.confidence_gate(0.9)["action"], "放行")

    def test_14_jurisdiction_hard_reject_with_audit(self):
        self.assertEqual(self.g.jurisdiction_gate("海外X", ["境内A"])["action"],
                         "拒绝")
        self.assertEqual(len(self.audit.by_target("海外X")), 1)
        self.assertEqual(self.g.jurisdiction_gate("境内A", ["境内A"])["action"],
                         "放行")

    def test_15_dual_source_rule(self):
        self.assertEqual(self.g.dual_source_gate(["s1", "s2"])["action"],
                         "允许否定")
        r = self.g.dual_source_gate(["s1"])
        self.assertEqual(r["action"], "挂起")
        self.assertIn("双源不足", r["reason"])


class TestPrecedentLedger(unittest.TestCase):
    def test_16_append_only_and_norm(self):
        with tempfile.TemporaryDirectory() as td:
            led = PrecedentLedger(os.path.join(td, "l.db"))
            led.record("站点A 重复抓取", "限速处理", "判例001")
            led.record("站点A 重复抓取", "限速处理", "判例002")
            led.record("站点A重复抓取", "查不清", "证据不足")
            m = led.match("站点A 重复抓取")  # 归一后同特征
            self.assertEqual(len(m), 3)
            self.assertEqual(m[0]["verdict"], "限速处理")
            self.assertEqual(m[2]["verdict"], "查不清")
            self.assertEqual(led.count(), 3)


class TestDimensionCheckup(unittest.TestCase):
    def setUp(self):
        self.ck = DimensionCheckup()

    def test_17_four_dims_independent(self):
        recs = [{"id": "r1", "url": "http://a",
                 "updated_at": "2026-12-01T00:00:00Z", "reachable": True},
                {"id": "r2", "url": "", "updated_at": None, "reachable": False}]
        s = self.ck.score(recs)
        self.assertEqual(set(s), {"时间", "空间", "标识", "可达"})
        self.assertEqual(s, {"时间": 0.5, "空间": 0.5, "标识": 1.0, "可达": 0.5})

    def test_18_duplicate_id_fails_identity(self):
        r = self.ck.check({"id": "r1", "url": "http://b", "reachable": True},
                          seen_ids={"r1"})
        self.assertFalse(r["标识"]["ok"])
        self.assertTrue(r["可达"]["ok"])


class TestRetrievalExam(unittest.TestCase):
    def setUp(self):
        self.exam = RetrievalExam()
        self.corpus = {"d1": "Knowledge Graph 构建实录",
                       "d2": "检索增强生成治理"}

    def test_19_three_kinds_pass(self):
        r = self.exam.run(self.corpus, [
            {"query": "knowledge graph", "expect": ["d1"], "kind": "全拼"},
            {"query": "kg", "expect": ["d1"], "kind": "缩写"},
            {"query": "检索 治理", "expect": ["d2"], "kind": "关键词"}])
        self.assertTrue(r["passed"])

    def test_20_no_hit_fails(self):
        r = self.exam.run(self.corpus, [
            {"query": "不存在的词", "expect": ["d1"], "kind": "关键词"}])
        self.assertFalse(r["passed"])
        self.assertEqual(r["results"][0]["hits"], [])


class TestAuditAndCompliance(unittest.TestCase):
    def test_21_audit_log_complete(self):
        with tempfile.TemporaryDirectory() as td:
            a = AuditLog(os.path.join(td, "a.db"))
            a.log("入库", "rec-9", "三闸全过", actor="gates")
            entry = a.tail(1)[0]
            for k in ("ts", "actor", "action", "target", "basis"):
                self.assertIn(k, entry)
            self.assertEqual(len(a.by_target("rec-9")), 1)

    def test_22_compliance_field_level(self):
        c = ComplianceTags()
        tagged = c.tag({"name": "公开标题", "avatar": "头像URL"},
                       {"avatar": ComplianceTags.AUTHORIZED})
        self.assertEqual(tagged["_compliance"]["avatar"], "授权可展")
        self.assertNotIn("avatar", c.filter_export(tagged))
        self.assertIn("avatar", c.filter_export(tagged, authorized=True))
        with self.assertRaises(ValueError):
            c.tag({"x": 1}, {"x": "机密"})


class TestSecondCirclePlaceholders(unittest.TestCase):
    def test_23_placeholders_raise_not_implemented(self):
        for cls, method in ((MultiSourceFusion, "fuse"),
                            (PatrolScheduler, "schedule"),
                            (QuotaProbe, "probe")):
            with self.assertRaises(NotImplementedError):
                getattr(cls(), method)()


if __name__ == "__main__":
    unittest.main()
