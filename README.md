# Container Image GC Cutover Validator

零第三方依赖的容器镜像垃圾回收切回**协调器参考实现 + 确定性验收器**。它建模
镜像层链、跨仓库标签、活动拉取、运行容器、失败暂存区和可重启 GC 任务，验证
以下事故不再发生：

- 共享层仍被活动拉取引用时被 GC 删除；
- 容器从保留标签启动后找不到完整层链；
- GC 任务重启后把已经释放的层重复处理；
- 失败拉取的半成品长期残留；
- 引用索引、GC 任务和标签历史无限增长；
- GC 超出维护窗口或拉取 SLO 被回收流程显著拖慢。

本项目不调用真实容器运行时或 Registry；核心状态机和验收剧情是可直接移植到
containerd / 镜像仓库 GC 控制器的协议基线。真实线程基准使用进程内协调器和
线程并发，确定性验收使用虚拟时钟与固定种子，保证结果可复现。

## 运行

```bash
# 14 个 unittest：核心安全、重启幂等、清理、预算、CLI、多 seed、真实线程
python3 -m unittest discover -s tests -v

# 一键：编译、14 个测试、确定性 SLO 验收
./run_checks.sh

# 中文事故剧情和机器可读报告
python3 -m container_image_gc_validator acceptance \
  --seed 20261210 \
  --json artifacts/acceptance-report.json

# 真实多线程拉取/GC 并发冒烟
python3 -m container_image_gc_validator benchmark --pulls 96 --workers 8 --orphans 256
```

`acceptance` 在所有不变量和 SLO 检查通过时退出码为 `0`，否则为 `1`。当前默认
种子的报告为 `PASS`：拉取成功率 `99.2933%`、P95 比值 `1.0610`、真实无引用层
回收率 `100%`、GC 处理 `224ms / 30000ms`、失败半成品最大清理延迟 `5001ms`、
三类元数据内存合计约 `56 KiB / 14 MiB` 预算。

## 核心协议

### 1. 三类根引用与完整层链闭包

`ReferenceManager` 维护：

- `pull:<pull_id>`：活动拉取在解析 Manifest 后立即注册，覆盖整条层链，包括
  尚未下载完的共享父层；
- `container:<container_id>`：容器启动时先校验标签指向的 Manifest 和每一层
  均为 `present`，校验与引用注册在同一临界区完成；
- `tag:<repository>:<tag>`：当前保留/普通标签指向的 Manifest 完整层链；跨仓库
  批量更新在一次加锁验证后原子替换所有标签根。

反向索引 `layer -> root_ids` 使 GC 在删除每个候选层前都能重新检查引用。标签移动
后，旧标签根立即解除；若旧 Manifest 仍被运行容器或活动拉取引用，其层链继续保留。

### 2. GC 两阶段认领和终端墓碑

GC 不使用“扫描时无引用就直接删”的 TOCTOU 路径：

1. `plan_gc()` 快照候选层和数量；
2. 每个候选在删除前再次检查反向引用、层状态和维护窗口成本；
3. `present -> deleting` 并追加 `layer_claimed` WAL 事件；
4. `deleting -> deleted`，增加 `delete_calls`，写入 `Tombstone`，追加
   `layer_deleted`；
5. `publish_layer()` 遇到墓碑直接抛出 `TombstonedLayerError`，已删除层不会被
   GC 重启或过期任务重新发布成有效版本；
6. 每批受 `gc_batch_size` 和维护窗口成本约束，窗口不足时进入
   `window_exceeded`，不会声称完成。

### 3. GC 重启幂等

`GCJournal` 支持内存事件和 JSONL fsync 日志。GC worker 在任意批次后可被注入
中断；`resume_gc(run_id)` 重放同一 run 的删除事件：

- 已写墓碑的层只计入 `reconciled_deleted`，不再调用删除；
- 停在 `deleting` 的认领记录继续完成一次删除；
- 剩余 `present` 候选重新计算并分批处理；
- 每个孤儿层的 `delete_calls` 恒为 `1`，日志中 `layer_deleted` 事件数等于实际
  候选数。

### 4. 失败拉取半成品的有界清理

失败拉取保留 `staging/<pull_id>/<digest>.part` 逻辑工件和部分写入字节数，并设置
`failed_at + failed_pull_grace_ms` 过期时间。`reap_staging()` 按批次清理到期
工件；`cleanup_due_staging()` 循环到本轮到期队列清空。从未成为有效层的
`staging` 层记录会随工件删除；已提交的共享层仍由引用索引和 GC 规则管理。

默认上界为 `grace 5000ms + cleanup bound 7000ms`；验收剧情在虚拟时钟推进
`grace + 1ms` 后清理，最大延迟为 `5001ms`。

### 5. 固定内存预算

- 引用索引使用 `MemoryBudget` 记账根记录和反向映射，超预算立即拒绝；
- GC run 只保留最近 128 条 item，已完成 run 进入按条数和字节双限制的
  `BoundedByteLog`；
- 标签历史是 `deque(maxlen=tag_history_max_entries)` 加字节预算的环形日志，
  超出后淘汰最旧记录；
- 拉取、容器和暂存记录只保存当前状态与有限指标，不保存无界事件全量。

`ImageGCCutover.memory_report()` 返回三类预算的 used/peak/limit 和
`within_budget`。

## 目录

```text
container_image_gc_validator/
  models.py        # Layer/Manifest/Tag/Root/Pull/Container/GCRun/Config
  clock.py         # SystemClock 与可推进的 VirtualClock
  errors.py        # 链缺失、墓碑、预算、窗口等类型化错误
  budget.py        # MemoryBudget 与 BoundedByteLog
  references.py    # 根引用、层反向索引和闭包校验
  journal.py       # GC JSONL append-only 重启日志
  gc.py            # 规划、批次、认领/删除、恢复和幂等对账
  engine.py        # 线程安全门面：catalog/pull/container/tag/GC/清理
  metrics.py       # 计数、P95 和清理延迟
  slo.py           # 确定性拉取延迟模型
  simulator.py     # 中文竞态剧情和 AcceptanceReport
  benchmark.py     # 真实 ThreadPoolExecutor + GC 并发冒烟
  cli.py           # acceptance / demo / benchmark 命令
tests/
  test_core_safety.py
  test_acceptance_and_concurrency.py
run_checks.sh
pyproject.toml
```

## Python API

```python
from container_image_gc_validator import ImageGCCutover, ValidatorConfig
from container_image_gc_validator.models import digest_for_seed

config = ValidatorConfig(
    maintenance_window_ms=30_000,
    gc_batch_size=64,
    reference_memory_budget_bytes=8 * 1024 * 1024,
    gc_task_memory_budget_bytes=4 * 1024 * 1024,
    tag_history_memory_budget_bytes=2 * 1024 * 1024,
    tag_history_max_entries=64,
    failed_pull_grace_ms=5_000,
    staging_cleanup_bound_ms=7_000,
    pull_success_target=0.99,
    p95_overhead_limit=0.15,
    recovery_target=0.95,
)

engine = ImageGCCutover(config=config)
base = digest_for_seed("base")
app = digest_for_seed("app")
engine.add_layer(base, 24 * 1024 * 1024)
engine.add_layer(app, 42 * 1024 * 1024, parent_digest=base)
manifest = engine.add_manifest([base, app])
engine.put_tag("registry.example/app", "stable", manifest.digest)

engine.start_container("c-1", "registry.example/app", "stable")
pull = engine.start_pull("registry.example/app", "stable", pull_id="pull-1")
engine.complete_pull(pull.pull_id)

report = engine.run_gc(run_id="gc-1")
assert report.status.value == "completed"
assert engine.verify_invariants() == []
assert engine.memory_report().within_budget
```

重启场景可传入 `journal_path`，先以 `fault_after_deletes=N` 中断，再调用
`engine.resume_gc(run_id)`。完整可复现剧情直接使用：

```python
from container_image_gc_validator import run_acceptance

report = run_acceptance(seed=20261210)
assert report.success
print(report.render_text())
```

## 验收口径

| 要求 | 实现/验证 | 默认结果 |
| --- | --- | --- |
| 活动拉取、容器、保留标签引用层不可删 | 三类根闭包 + 删除前反向引用复查 + 14 个测试 | 0 个不变量错误 |
| 已删除层不能重新成为有效版本 | 终端 `DELETED` + `Tombstone`，发布抛错 | 墓碑发布被阻止 |
| GC 重启不重复处理 | JSONL 事件重放、幂等状态机、`delete_calls == 1` | 112/112 层仅删除一次 |
| 失败半成品有界清理 | TTL、批次 reaper、虚拟时钟断言 | 最大 5001ms <= 7000ms |
| GC 在维护窗口完成 | 窗口成本与批次停止条件 | 224ms <= 30000ms |
| 拉取成功率 >= 99% | 283 次确定性拉取含 2 次注入失败和重试 | 99.2933% |
| 正常拉取 P95 增加 <= 15% | 同工作负载基线/GC 并发延迟样本 | 比值 1.0610 |
| 真实无引用层回收 >= 95% | 112 个已知孤儿层 ground truth | 100% |
| 引用/GC/标签历史固定内存 | 字节预算、环形缓冲、峰值报告 | 约 56 KiB / 14 MiB |

真实线程并发由 `tests/test_acceptance_and_concurrency.py` 中的线程池/GC 用例
覆盖，只强制不变量、成功率和内存预算；微秒级实时 P95 在共享主机上容易受其他
任务调度噪声影响，因此 15% P95 门禁由固定种子的确定性延迟模型和 CLI 验收稳定
裁决。需要观察实时开销时可运行 `benchmark`，并在安静机器上使用
`--strict-slo`。

## 生产映射

该参考实现的锁与内存表可映射为生产组件：

- `ReferenceManager` -> containerd/Registry 元数据中的
  `leases + images + containers + repositories/tags` 引用闭包；
- `GCRun/GCItem` -> GC 任务表和 `BEGIN IMMEDIATE` 认领事务；
- `GCJournal` -> 持久化 GC WAL 或任务事件表；
- `Tombstone` -> content store 的 deleted/tombstone 记录，配合内容寻址拉取的
  新获取代次策略；
- `StagingArtifact` -> `ingests/`、临时 upload 目录和后台 reaper；
- `BoundedByteLog` -> 有界 tag history、GC run history 和内存缓存预算。

关键顺序始终是：先注册根引用并验证完整链，再规划；删除前在同一线性化事务中复查
引用和状态；先持久化 claim/deleted 事件，再执行物理删除；重启只做对账和续跑。
