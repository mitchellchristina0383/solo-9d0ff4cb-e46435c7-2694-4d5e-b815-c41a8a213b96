# 列车制动试验压力异常查询（双盘容错 · 分块校验只读归档网页）

Flask 网页 + Docker Compose。制动归档有**原盘**与**镜像**两份只读 CSV 副本，
两份副本可能各坏一段。系统为只读 CSV 配一份**从完好归档预生成的分块清单**，
按整行分块登记每块的字节范围、SHA-256 与所含车号；每块必须校验通过才计入
结果；原盘读不到或校验不符时自动改用镜像同一块；两盘同一块都不可用时，按
清单车号把相关查询标为“不完整”，并逐笔列出缺失块。其余查询的越界总数与
最早 20 条仍然准确。共享扫描与中途加查（补齐）都遵守同一套规则，归档从不
整份读入内存。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

镜像内只运行一个 gunicorn worker（gthread 16 线程），所有查询共享进程内的
同一个分块读取器。容器根文件系统只读，仅 `/tmp` 为 tmpfs：每次重置时把
完好主档复制到 `/tmp/brake-dual-archive/disk-original` 与
`/tmp/brake-dual-archive/disk-mirror`，并按所选样例注入确定性损坏。

本地开发（无 Docker 时）：

```bash
python3 -m venv .venv        # 若系统 Python 缺 ensurepip，可用 --without-pip 后 bootstrap pip
.venv/bin/pip install -r requirements.txt pytest
.venv/bin/gunicorn --workers 1 --threads 16 --bind 127.0.0.1:8000 app.wsgi:app
# 或 .venv/bin/python -m pytest tests -q
```

## 故障样例（网页重置时可选）

点击“按所选样例重置”会清空查询、重建两份磁盘副本并从头扫描。下拉框三选一：

| 样例 | 注入方式 | 预期行为 |
| --- | --- | --- |
| **两盘错开损坏** `staggered`（默认） | 原盘坏一个块、镜像坏**另一个**块（ shipped 数据为块 `#111` 与 `#222`） | 每块至少一盘完好；坏块经“原盘校验失败→镜像补回”恢复；**所有查询完整且与参考实现一致**；两盘实读字节都非零 |
| **两盘同块损坏** `same` | 两盘在**同一个块**（shipped 清单为块 `#146`，`[79509,80052)`，12 行，含 5 个车号）同时翻转字节 | 该块两盘均 SHA-256 不符 → 登记为缺失块并跳过；清单中含这些车号的查询标 **结果不完整**、逐笔列出缺失块；不含该车号的查询（如 `CR200-301`）总数与最早 20 条仍准确 |
| **两盘均完好** `healthy` | 两份副本均与完好归档一致 | 原盘供数全部块，镜像零读取（对照） |

损坏是块内确定性单字节翻转（文件大小与偏移不变，SHA-256 失配），用于模拟
“坏一段”。代码同时处理真正的读失败（`OSError`/短读/文件打不开），并有
`tests/test_redundancy.py::test_unreadable_original_disk_falls_back_to_mirror`
覆盖原盘整个不可读时回退镜像。

## 分块清单（manifest）

清单文件：`app/data/brake_tests.manifest.json`（随镜像 `COPY app` 发布，
由完好的 `app/data/brake_tests.csv` 预生成；运行时按
`<CSV 去后缀>.manifest.json` 自动发现，找不到则在内存中流式重建）。

每条块记录：

```json
{
  "index": 146,
  "start": 79509, "end": 80052, "length": 543,
  "sha256": "……该字节区间的 SHA-256……",
  "rows": 12,
  "vehicles": ["CR300-201", "CR400-101", "CRH1-001", "CRH2-042", "CRH6-021"]
}
```

- 分块单位是**整行**：块边界与 CSV 行边界对齐，块区间连续且覆盖全部数据
  字节（首块起点 = 表头长度 36，末块终点 = 文件大小 181445）。
- 顶层还有 `format`、`source`、`size`、`data_start`、`chunk_rows`、
  整文件 `source_sha256` 与 `chunks[]`。
- 重新生成（确定性）：

```bash
.venv/bin/python tools/build_manifest.py \
  --input app/data/brake_tests.csv \
  --output app/data/brake_tests.manifest.json \
  --chunk-rows 12
# 也可对自行生成的样本重新生成 CSV 后再生成清单：
.venv/bin/python -I tools/generate_sample.py --rows 4000
```

> 块大小选择：内置演示用 12 行/块（334 块），使“同块损坏”只波及 5 个车号，
> 网页上可同时看到“不完整查询”和“仍准确的查询”。测试使用 20–50 行/块的
> 小型确定性归档。

## 校验、回退与不完整判定

1. 共享读取器按清单顺序逐块获取：`ChunkStore.acquire_with_attempts` 先用
   `os.pread` 读原盘 `[start,end)` 的精确字节，校验长度与 SHA-256；失败则
   对镜像同一块做同样尝试。
2. **只有校验通过的块才被拆成行并广播/计入结果**。校验失败块的已读字节仍
   计入该盘“实读字节数”（字节确实从盘上读出）。
3. 两盘同一块都失败：该块进入 `missing_chunks`（含字节范围、SHA-256、车号、
   两盘各自的失败原因），扫描继续后续块。
4. 每笔查询在序列化时按 `query.vehicle ∈ missing_chunk.vehicles` 计算：
   - 命中任何双失块 → `complete=false`、`missing_chunks` 逐笔列出影响本车的块，
     页面显示“越界次数是下界、最早 20 条可能不完整”；
   - 未命中 → `complete=true`，结果与全归档参考实现逐字节一致。
5. 中途加查的补齐重放同样经过 `ChunkStore` 逐块校验与双盘回退，其重放字节
   计入对应磁盘计数；不是另开一条绕过校验的读取路径。

## 查询语义

- 归档按时间升序，字段：`timestamp,vehicle,pressure_kpa,note`；车号精确
  匹配；压力上下限可单独留空（留空即该侧不限）。
- **越界次数**统计所有可用块，**明细**只列最早 20 条（按归档时间顺序）。
- 任意多笔查询共享一个后台分块扫描器：首笔查询随扫描广播；中途加入的查询
  先用自己的块重放 `[数据起点, attach_offset)` 已扫前缀（`catch_up_rows`），
  再进入广播队列（`shared_rows`）；`attach_offset` 之后的块物理读取一次并
  同时广播。每订阅队列上限 `QUEUE_LIMIT`；补查队列溢出时按既有 rebase 机制
  前移补齐目标并丢弃待补广播行（`rebases` 计数），原扫描不被慢补查拖死；
  真正追平的慢消费者才施加背压。撤销查询只关闭该订阅，读取器与其他查询继续。
- 内存有界：最大缓冲单元是一个块（内置数据约 0.5–9 KB；50 万行级归档按
  200 行/块也仅约 10 KB/块），加上有界队列；归档从不整份读入内存。

## 网页功能

- 车号输入带清单全部车号的自动补全；故障面板里的车号是可点击芯片，点击即
  填入查询框。
- “样例扫描放慢”滑块（0–200 ms/行）实时调速，便于观察中途加查。
- 顶部统计：归档大小、游标、共享/补查行数、行数合计、广播行、订阅数、状态，
  以及**原盘实读字节 / 镜像实读字节**（悬停可见精确字节数）。
- “双盘副本 · 分块清单校验”面板：样例说明与注入计划、两张磁盘卡片
  （实读字节、读取调用、校验通过块、校验不符、读错误、路径）、334 格
  分块状态图（绿=原盘直过 / 橙=镜像补回 / 红=两盘缺失 / 灰=待扫，悬停看
  范围与车号）、异常块明细、全局缺失块逐笔清单。
- 每笔查询卡片：状态徽章 + “记录完整 / 结果不完整”徽章；不完整时红色横幅
  说明口径并逐笔列出缺失块（范围、完整 SHA-256、所含车号、两盘尝试结果）；
  明细表仍展示可用块中的最早 20 条并附部分性提示；可单独撤销。
- 重置时选择故障样例；重置响应即包含新样例的计划与全量状态。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/` | 网页 |
| `GET` | `/healthz` | 健康检查（compose healthcheck 使用） |
| `GET` | `/api/state` | 全量快照：`runs[]`、`archive`（含 `chunk_status`、`missing_chunks`、`disk_bytes_read`）、`redundancy`（两盘统计、注入计划、缺失块）、`manifest` 摘要 |
| `GET` | `/api/manifest` | 完整清单（每块范围/SHA-256/车号） |
| `POST` | `/api/queries` | `{vehicle, low?, high?}` → 201 运行记录（含 `complete`、`missing_chunks`） |
| `POST` | `/api/queries/<id>/cancel` | 撤销单笔查询 |
| `POST` | `/api/delay` | `{delay_ms}` 调整每行扫描间隔 |
| `POST` | `/api/reset` | `{scenario: "staggered"|"same"|"healthy"}` 重建双盘并清空查询 |

## 统计口径

- `archive.physical_rows`：共享读取器从**校验通过块**中发出的数据行数
  （同块损坏时小于总行数）。
- `archive.replay_rows` / 每个 run 的 `scan.catch_up_rows`：中途查询为补齐
  前缀而逐行重放的行数（重放按块读盘并校验）。
- `redundancy.disks[].bytes_read`：该盘所有 `pread` 实际返回的字节数累计
  （共享扫描 + 补查重放；包含校验不符的坏块字节）。
- `checksum_failures` / `read_errors` 分别统计哈希不符与读失败的块尝试次数。

## 开发与测试

```bash
.venv/bin/python -m pytest tests -q          # 37 个测试
```

- `tests/test_archive.py`、`test_api.py`、`test_catch_up_overflow.py`：
  基线共享读取/中途加查/API 行为（仍全部通过，旧单文件读取器保留在
  `app/archive.py`、`app/query.py`）。
- `tests/test_manifest.py`：清单分块连续性、字节范围、SHA-256、车号集合、
  JSON 往返。
- `tests/test_redundancy.py`：双盘校验回退、原盘不可读、两种故障下的查询
  精确性/不完整标注、中途加查、小队列 rebase、撤销隔离。
- `tests/test_redundancy_api.py`：Flask API 端到端（重置样例、状态/清单、
  两种故障 + 中途加查）。

交付核对与实测记录见 [`docs/DELIVERY.md`](docs/DELIVERY.md)。

## 目录

```
app/manifest.py        分块清单数据结构、流式构建、JSON 读写
app/chunk_store.py     双盘精确范围读取、SHA-256 校验、A→B 回退、逐盘字节计数
app/scenario.py        完好主档 → 两份故障副本的确定性样例构建（错开/同块/完好）
app/redundant.py       分块共享读取器、块感知补齐订阅、完整性标注查询管理
app/demo.py            进程级状态：清单 + 双盘运行时 + 读取器 + 查询管理 + 重置
app/query.py           查询定义、越界判定、结果聚合（基线，被冗余栈复用）
app/archive.py         基线单盘共享读取器（保留，旧测试使用）
app/__init__.py        Flask 应用与 JSON API
app/templates/index.html / app/static/app.js / style.css  网页
app/data/brake_tests.csv                完好只读样例归档（4000 行）
app/data/brake_tests.manifest.json      预生成清单（334 块 × 12 行）
tools/generate_sample.py                确定性样例 CSV 生成器
tools/build_manifest.py                清单预生成工具
tests/                  单元 + API 端到端测试
Dockerfile / docker-compose.yml        容器启动（含 healthcheck、只读根 FS、/tmp tmpfs）
```
