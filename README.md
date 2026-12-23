<!-- mcp-name: io.github.tanbopiao/self-healing-pipeline -->
# self-healing-pipeline 自愈式数据管道算子包

[中文](README.md) | English

自愈式数据管道治理算子包：把《自愈式数据管道 · 大规模公开数据采集的治理方法》白皮书的算子可迁移部分收编为纯标准库单文件。
Self-healing data pipeline governance operators — pure stdlib, single file.

**官方发布页**：<https://www.huodouai.com/whitepaper/self-healing-data-pipeline.html>

> 命名区分：本包是**数据采集管道治理**（混乱分类/幂等队列/质量闸/判例账本），与同作者 `nuwa-selfhealing`（女娲·双引擎**图拓扑修复**）不同域，勿混淆。

核心主张：采集的护城河不在「采到」，而在「采得干净、错得起、能自愈」。

## 安装

```bash
pip install self-healing-pipeline
```

零第三方依赖，纯标准库单文件（`self_healing_pipeline.py`，约 560 行）。

## 9 项第一圈算子

| # | 算子 | 说明 |
|---|------|------|
| 1 | ChaosClassifier | 混乱四分类器：身份混乱/位置漂移/重复冗余/时效腐烂，输出分类依据 |
| 2 | IdempotentQueue | 增量幂等队列：幂等键去重、清单展开、重跑不重做（SQLite） |
| 3 | BackoffGate | 退让式限流三态机：预防节流（不用满）/熔断整波退回/窗口重置恢复，状态可持久化 |
| 4 | QualityGates | 质量三闸：模糊降置信挂待核（只降不拒）/属地校验硬拒绝留痕/双源核实否定性动作 |
| 5 | PrecedentLedger | 判例账本：裁决追加式登记、按特征归一匹配、只增不覆盖（SQLite） |
| 6 | DimensionCheckup | 分维体检：时间/空间/标识/可达四维独立出数，第三方可重算 |
| 7 | RetrievalExam | 质量出口检索考试：全拼/缩写/关键词命中检查，不出数即不合格 |
| 8 | AuditLog | 入库留痕：动作全日志（时间＋依据），SQLite 追加式 |
| 9 | ComplianceTags | 合规分层标记：「公开可采/授权可展」字段级分层，未授权导出自动剥离 |

## 用法

```bash
self-healing-pipeline selftest   # 内置 34 例
self-healing-pipeline version
```

Python API：

```python
from self_healing_pipeline import (
    ChaosClassifier, IdempotentQueue, BackoffGate, QualityGates,
    PrecedentLedger, DimensionCheckup, RetrievalExam, AuditLog, ComplianceTags)

# 混乱四分类，先分类再治理
flags = ChaosClassifier(ttl_days=30).classify(
    {"id": "a1", "url": "http://x/1", "content": "正文",
     "updated_at": "2026-12-01T00:00:00Z"})

# 幂等队列：重跑不重做
q = IdempotentQueue("pipeline.db")
q.push("task-001")            # queued / duplicate
q.requeue_all()               # 熔断整波退回

# 退让式限流：预防不用满，限流信号即熔断，窗口重置自动恢复
gate = BackoffGate(quota=100, window_seconds=3600, safety=0.8)
if gate.allow():
    fetch()

# 质量三闸
g = QualityGates()
g.confidence_gate(0.4)                     # 降置信挂「待核」，只降不拒
g.jurisdiction_gate("海外X", ["境内A"])     # 属地硬拒绝（唯一硬拒绝闸）
g.dual_source_gate(["s1"])                 # 否定性动作双源不足 → 挂起不猜

# 判例账本：只增不覆盖，纠错成本递减
led = PrecedentLedger("pipeline.db")
led.record("站点A 重复抓取", "限速处理", "判例2026-001")
led.match("站点A重复抓取")

# 分维体检：四维独立出数
DimensionCheckup().score(records)   # {"时间":…, "空间":…, "标识":…, "可达":…}
```

## 诚实边界

- 混乱分类、缩写匹配、判例特征匹配均为规则版，非模型级语义判断。
- 第二圈为接口占位，如实抛 `NotImplementedError`：多源交叉置信融合（`MultiSourceFusion`）、自动巡逻回访调度（`PatrolScheduler`）、外部服务配额实时探测（`QuotaProbe`）。
- 第三圈不进包：实际采集执行器（爬虫/API 客户端）、存储引擎与服务化面板、调度 cron。
- 「消失比存在更难认定」：否定性动作必须双源核实，单源一律挂起。

## 自检

```bash
self-healing-pipeline selftest            # 内置 34 例
python -m unittest discover tests         # 单测 23 例
```

## 许可

Apache-2.0

<!-- PORTAL:START (auto portal links, do not remove) -->

---

<p align="center">🧩 <a href="https://www.modelscope.cn/profile/zongyuanroot">魔搭 · ModelScope 作品页</a></p>
<!-- PORTAL:END -->


## Contact / 联系

- Email: [195162494@qq.com](mailto:195162494@qq.com)
- Website / 官网: [huodouai.com](https://www.huodouai.com)


## FAQ

**What is self-healing-pipeline?**
self-healing-pipeline 自愈式数据管道算子包 (self-healing-pipeline) — 自愈式数据管道治理算子包：把《自愈式数据管道 · 大规模公开数据采集的治理方法》白皮书的算子可迁移部分收编为纯标准库单文件。 Self-healing data pipeline governance operators — pure st. It is an original work of the tanbopiao preservation network, aligned with the network's curation standard and actively maintained.

**Who maintains this repository?**
The [tanbopiao preservation network](https://github.com/tanbopiao) — maintainer site: [huodouai.com](https://huodouai.com).

**Is this part of a larger network?**
Yes. It belongs to the [tanbopiao preservation network](https://github.com/tanbopiao), whose curation standard this repository follows; see [huodouai.com](https://huodouai.com) for the maintainer site.

## Agent 一键接入

```bash
pip install self-healing-pipeline
```

- 自装手册：[docs/agent-setup.md](docs/agent-setup.md)
- 技能卡：[SKILL.md](SKILL.md)
