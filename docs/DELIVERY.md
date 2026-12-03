# 交付说明：制动归档双盘损坏容错与分块清单查询

日期：2026-12-03 · 分支：`main`（工作区改动，未提交）

## 1. 需求对照

| 需求 | 实现 | 自测证据 |
| --- | --- | --- |
| 两份副本各可能坏一段，原网页仍可查压力越界 | 网页沿用原查询表单/结果表；后端新增双盘栈，Flask 页面与 API 保持原路径与字段 | `tests/test_redundancy_api.py` 6 项；`/tmp/http_verify.py` 35 项 HTTP 检查两轮全过 |
| 看出哪些车的结果缺记录 | 每个 run 返回 `complete/incomplete/missing_chunks`；页面徽章 + 红色不完整横幅 + 缺失块逐笔清单 + 车号芯片 | `test_same_chunk_api_marks_affected_and_keeps_other_exact`；HTTP same 场景断言 |
| 只读 CSV 配从完好归档预生成的清单 | `app/data/brake_tests.manifest.json`（334 块）由 `tools/build_manifest.py` 用 `app/manifest.py` 流式生成；CSV 本身只读 | `test_manifest.py` 5 项；HTTP 校验全部 334 块范围/SHA 与原 CSV 一致 |
| 按整行分块，登记字节范围、SHA-256、所含车号 | `ChunkInfo{index,start,end,sha256,rows,vehicles}`；块边界对齐行、区间连续覆盖数据区 | 清单测试断言连续性、哈希、车号集合 |
| 每块校验通过才计入结果 | `ChunkStore.acquire_with_attempts` 先 `pread` 精确区间再校验长度+SHA；`RedundantArchiveReader` 只对验证通过的块拆行广播 | 引擎测试 + HTTP 计数（坏块 `physical_rows` 不计） |
| 原盘读不到/校验不符 → 镜像同块 | 固定 A（原盘）优先、B（镜像）回退；处理 OSError、短读、文件打不开、SHA 不符 | `test_unreadable_original_disk_falls_back_to_mirror`、`test_corrupt_original_chunk_fails_checksum_and_mirror_serves`、staggered 场景 |
| 两盘同块都不可用 → 按清单车号标查询不完整并逐笔列缺失块 | 读者登记 `missing_chunks`（含两盘 attempts 原因）；`RedundantQueryRun` 按 `vehicle ∈ chunk.vehicles` 过滤；前端逐块渲染 | same 场景单测/API/HTTP 三层断言块 `#146` 与 5 个受影响车号 |
| 其他查询越界总数与最早 20 条准确 | 不涉及双失块的 run 直接与参考实现比对 count 与前 20 时间戳 | staggered 3 笔、same 中 `CR200-301`、healthy `CRH3-007` 全部精确 |
| 共扫与中途补查都守规则 | 共享扫描与订阅补齐重放都走 `ChunkStore` 校验/回退；保留广播队列、rebase、背压 | `test_staggered_..._midstream_add`、`test_same_fault_midstream_...`、`test_redundant_catch_up_overflow...`；HTTP 中途加查 cc=81/122 |
| 归档不整份读入内存 | 读取单位为块（内置 12 行≈0.5 KB/块；默认 200 行≈9 KB/块）；清单仅元数据 132 KB；复制副本用 1 MiB 缓冲 | 代码审查；测试以小块（20–50 行）运行 |
| Docker Compose 启动 | 更新 `docker-compose.yml`（新环境变量、healthcheck、只读根 FS + `/tmp` tmpfs）；Dockerfile `COPY app` 含清单 JSON；`.dockerignore` 明确不排除 `app/data` | YAML 解析通过；本地以与 CMD 相同的 gunicorn 参数（1 worker/16 threads/gthread）实跑 |
| 重置可选错开/同块样例 | `POST /api/reset {scenario}`；页面下拉三选一 + 确认；`app/scenario.py` 确定性注入 | API 测试 + HTTP 两轮；页面 HTML 含控件 |
| 查看两盘实读字节数 | `redundancy.disks[].bytes_read`（含坏块读取字节）+ 顶部两个统计项 + 两张磁盘卡片 | HTTP 实测 A/B 字节均非零（staggered A=191244 B=545） |
| 交付前核对、自测两种故障与中途加查、说明实现/实测/未完成 | 本文件 + README；全量 pytest + HTTP E2E + 语法/编译检查 | 见下 |

## 2. 实现结构与数据流

```
tools/build_manifest.py ──生成──> app/data/brake_tests.manifest.json（随镜像发布）
app/data/brake_tests.csv（完好主档，镜像内只读）
        │  重置 / 启动时 ScenarioRuntime.prepare(scenario)
        ▼
/tmp/brake-dual-archive/disk-original/brake_tests.csv（A 原盘，按样例注入坏块）
/tmp/brake-dual-archive/disk-mirror/brake_tests.csv  （B 镜像，按样例注入坏块）
        │
ChunkStore（每盘一个 O_RDONLY fd，os.pread 显式偏移；逐盘字节/失败计数）
        │  acquire_with_attempts(i)：A 精确读+SHA → 失败则 B；都失败返回 None+attempts
        ▼
RedundantArchiveReader（后台线程，按块顺序；验证通过才 parse_chunk_records →
        逐行带速广播；缺失块登记 missing_chunks 并跳过；块状态机 pending/
        served/recovered/missing）
        │  每个 QueryRun 一个 RedundantSubscription：
        │   中途加入 → 块感知重放前缀（同样过 ChunkStore）→ 有界队列广播；
        │   队列满且仍在补齐 → rebase 前移目标、清队列；追平慢消费者 → 背压
        ▼
RedundantQueryManager / RedundantQueryRun（复用基线 Query 越界判定与最早 20 聚合；
        to_dict 附加 complete / missing_chunk_count / missing_chunks）
        ▼
Flask API（app/__init__.py）→ app.js 轮询渲染（磁盘卡片、334 格块图、
        缺失块清单、run 完整性徽章与明细）
```

关键取舍：

- **清单粒度**：内置演示 CSV 选用 12 数据行/块（334 块）。该数据车号混合
  充分，200 行/块时每块含全部 12 个车号，同块故障会使所有查询不完整，无法
  在演示中同时展示“仍准确的查询”；12 行/块时规划器在中段选出的双损块
  `#146` 只含 5 个车号，其余 7 个车号可验证精确性。测试则用按车号分块的
  聚类归档（每车号连续 120 行、40 行/块），使故障定位完全确定。
- **字节计数口径**：`bytes_read` 统计 `pread` 实际返回的字节，包括随后
  SHA 不符的坏块字节——这才是“两盘实读字节数”；另有 `checksum_failures`、
  `read_errors`、`chunks_verified` 辅助解读。
- **不完整语义**：查询只针对一个车号；只要存在任一“两盘双失且清单车号
  包含该车号”的块，该查询即不完整（计数为可用块下界）。全局缺失块面板列出
  全部双失块；run 卡片只列与本车相关的块，但给出完整范围/哈希/车号/两盘
  失败原因。
- **向后兼容**：基线 `app/archive.py`、`app/query.py`、`app/demo.py` 旧
  读取器与全部 18 个原测试保留并通过；网页与 `/api/state` 原有字段
  （`physical_rows/replay_rows/broadcast_rows/...`、run 的 `count/earliest/
  scan.*`）语义不变，仅新增字段与新栈。

## 3. 实测结果（本沙箱，Python 3.11 +  venv：Flask 3.1.3 / gunicorn 23 / pytest 9）

### 3.1 自动化测试

```
.venv/bin/python -m pytest tests
.....................................                                    [100%]
37 passed in 24.09s
```

分布：`test_archive.py` 9、`test_api.py` 7、`test_catch_up_overflow.py` 2
（基线 18 个全绿）；新增 `test_manifest.py` 5、`test_redundancy.py` 8、
`test_redundancy_api.py` 6（共 19）。

另执行：`node --check app/static/app.js` 通过；
`python -m compileall app tools/build_manifest.py` 通过；
`docker-compose.yml` 经 PyYAML 解析通过（service `brake-archive`，端口
8000，healthcheck 齐备）。

### 3.2 真实 HTTP 端到端（gunicorn 1 worker/16 threads，与 Docker CMD 同形）

脚本 `/tmp/http_verify.py` 对运行中的服务器依次执行：清单校验 → staggered
（6 ms/行慢扫，3 笔查询含两笔中途加查）→ same（8 ms/行，3 笔含中途加查）
→ 非法 scenario 校验 → healthy。**连续两轮，每轮 35 项检查全部 PASS**
（第二轮日志 `/tmp/http_verify_run2.log`：`35 PASS`、无 FAIL）。

shipped 归档（4000 行 / 181445 B / 334 块 × 12 行）实测关键数字：

**staggered（A 坏块 #111，B 坏块 #222；A 优先）**

- 块状态：`served=333, recovered=1, missing=0`；镜像补回的正是 A 的坏块
  `#111`（长度 545 B）。
- 两盘实读字节：A = **191,244 B**（334 块首读 + 两笔补查重放的前缀块，
  含坏块字节；checksum_failures=1），B = **545 B**（补回 #111；
  B 自己的坏块 #222 因 A 完好而不会被触及，符合“仅失败才回退”）。
- 结果对参考实现全部精确：
  - `CRH1-001`（high 680）：count=**6**（参考 6），最早 20 条时间戳一致；
  - 中途加入 `CR400-101`（400–520）：count=**323**（参考 323），
    补齐 81 行 + 共享 3919 行 = 4000；
  - 中途加入 `DJ-900`（high 700）：count=**7**（参考 7），
    补齐 122 + 共享 3878 = 4000。

**same（两盘同坏块 #146 `[79509,80052)`，12 行，
车号 `CR300-201/CR400-101/CRH1-001/CRH2-042/CRH6-021`；注入字节
偏移 79779：0x65→0x9a）**

- 两盘对 #146 均返回 `SHA-256 mismatch (chunk corrupted)`；
  `missing_chunks` 恰好 1 条，attempts 两条均失败。
- 磁盘计数：A = **184,143 B**（checksum_failures=1），
  B = **543 B**（即 #146 区间长度，checksum_failures=1）。
- 首查 `CR300-201`（high 680）→ `complete=false, missing_chunk_count=1`，
  缺失块清单含完整范围/哈希/车号/两盘原因；中途加查 `CR400-101`
  （400–800）同样 `complete=false`。
- 不受影响的中途查询 `CR200-301`（high 680）→ `complete=true`，
  count=**6**（参考 6），最早 20 条与参考一致，`catch_up_rows>0`。

**healthy**：`CRH3-007`（500–700）count=**9**（参考 9），完整标志为真。

服务器日志（`/tmp/gunicorn-final.log`）无 traceback；多次 reset 后旧线程/
fd 清理未产生错误。

### 3.3 网页 DOM 级冒烟（jsdom 24 执行真实 `app.js`）

用 jsdom 加载真实 `index.html`（把外部 `app.js` 内联执行），`fetch` 代理到
运行中的 gunicorn，驱动真实的下拉框/重置按钮/表单提交事件，**20/20 检查通过**
（脚本在仓库外 `/tmp/uismoke/smoke.mjs`）：

- 首屏：334 个块状态格、2 张磁盘卡片、staggered 横幅与 `#111/#222` 注入
  计划、车号 datalist 12 项、磁盘字节统计非占位；
- 通过 UI 把样例切到 `same` 并点重置（confirm 桩为 true）：横幅变“同块损坏
  样例”，故障计划中 `#146` 在两盘各出现一次；
- 表单提交受影响车 `CR300-201`（high 680）：run 卡片出现“结果不完整”
  徽章、`.run-missing` 含块 `#146` 且两盘各一条失败尝试、全局缺失面板列出
  `#146`、块图 `data-index="146"` 为 `state-missing`、镜像卡片实读
  `543 B`；
- 再提交不受影响的 `CR200-301`：徽章“记录完整”、越界次数 `6`、明细表有
  行、缺失块容器为空；
- UI 切回 staggered 重置：run 卡片清空、横幅恢复；全程无未捕获页面错误。

### 3.4 复现实验

```bash
# 单元/API 测试
.venv/bin/python -m pytest tests -q

# 本地起服务（等价容器 CMD）
DISK_RUNTIME_DIR=/tmp/brake-dual-final \
  .venv/bin/gunicorn --workers 1 --threads 16 --timeout 120 \
  --bind 127.0.0.1:8000 app.wsgi:app

# 另开终端跑 HTTP E2E（脚本在 /tmp，仓库外）
.venv/bin/python /tmp/http_verify.py
```

网页人工核对路径：打开 http://localhost:8000 → 下拉选“两盘同块损坏”→
重置 → 放慢滑块调到约 10–30 ms → 先查 `CR300-201`（应出现红色“结果不完整”
与块 #146 清单），中途再查 `CR200-301`（应“记录完整”、count=6）；切回
“两盘错开损坏”重置后查 `CR400-101` 应得 323 且两盘字节均增长。

## 4. 未完成项与限制（如实说明）

1. **本沙箱没有 Docker 引擎/CLI**（仅有基础镜像里的 `docker-entrypoint.sh`
   占位脚本，无 dockerd、无 docker compose 插件），因此未能在此环境实际
   执行 `docker compose up --build`。已做到：compose YAML 解析校验、
   Dockerfile 与新文件/清单的 COPY 路径核对、`.dockerignore` 核对、并用与
   Dockerfile 完全相同的 gunicorn 参数在 venv 中实跑全部 API/HTTP 验证。
   在有 Docker 的交付环境执行 `docker compose up --build` 应可直接启动
   （镜像内 Python 3.11-slim + requirements，清单 JSON 随 `COPY app`
   进入 `/app/app/data/`，运行时在 `/tmp` tmpfs 建盘）。
2. **未做真实浏览器（Chrome/Playwright）截图/视觉验证**；已用 jsdom 执行
   真实前端脚本并驱动事件完成 20 项 DOM/交互断言（见 3.3），`node --check`
   通过、静态资源 200；CSS 布局与配色未在真实浏览器中目检。
3. 故障样例是**确定性字节翻转**（稳定复现 SHA 失配与回退路径），不是真实
   坏道/介质 EIO；真正的读异常分支（`OSError`/短读/盘文件缺失）由
   `ChunkStore` 与单元测试覆盖，但未在容器内制造内核级读错误。
4. 演示清单固定 12 行/块；若更换归档规模或希望更粗粒度，用
   `tools/build_manifest.py --chunk-rows N` 重新生成并（可选）设置
   `CHUNK_ROWS`（仅在清单缺失时内存构建使用）。重置接口除 `scenario` 外
   还兼容 `fault/mode/sample` 字段与 `staggered/same/healthy` 的常见别名
   及中文样例名（`normalize_scenario`）。
5. 按惯例**未执行 git commit**（用户未要求）；工作区包含全部新增/修改文件，
   测试产生的 `.venv/`、`__pycache__/`、`.pytest_cache/` 已被
   `.gitignore`/`.dockerignore` 排除。交付前最终状态：`pytest` 37 passed、
   `compileall`/`node --check` 通过、HTTP E2E 两轮 35/35、jsdom 20/20。
6. 验证用的本地 gunicorn/jsdom 进程均已停止；仓库外 `/tmp` 下的验证脚本
   与临时运行时目录不影响交付。
