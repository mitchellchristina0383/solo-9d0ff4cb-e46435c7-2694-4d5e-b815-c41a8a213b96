# 列车制动试验压力异常查询（只读归档网页）

Flask 网页 + Docker Compose。按车号与压力上下限查询内置的只读 CSV 归档，
统计越界次数并列出最早 20 条。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

镜像内只运行一个 gunicorn worker（多线程），因为所有查询必须共享同一个
进程内的归档读取器。归档以只读方式使用；容器根文件系统为只读，仅 `/tmp`
为 tmpfs。

## 查询语义

- 归档按时间升序，单文件 CSV，字段：`timestamp,vehicle,pressure_kpa,note`。
- 车号精确匹配；压力上下限可单独留空（留空即该侧不限）。
- **越界次数**统计全归档，**明细**只列最早 20 条（按归档时间顺序）。
- 归档从不整份读入内存。

## 共享读取（中途加查）

`app/archive.py` 中只有一个后台 `ArchiveReader` 从头到尾顺序读归档，每读
一行就广播给所有订阅（查询）。由此：

1. **中途加查补齐**：第二笔查询在订阅时记录读取器当前位置为
   `attach_offset`，先用自己的只读文件句柄逐行重放
   `[数据起点, attach_offset)` 的已扫部分（`catch_up_rows`），然后转入
   广播队列。
2. **余下共用一次读取**：`attach_offset` 之后的记录由读取器物理读取一次，
   同时广播给两笔查询（`shared_rows`），不会为第二笔再读一遍。
3. **互不影响**：撤销任一笔只关闭该查询自己的订阅和文件句柄；读取器与另一
   笔查询继续推进。读取器只在没有任何订阅时暂停，不空转。
4. **补查不拖慢原扫描**：补查查询的广播队列满时，读取器不会等待，而是把该
   查询的补齐目标前移并丢弃已入队的待补行，由该查询自己的句柄重放；原扫描
   因此照常推进（统计中的 `rebases` 即此类前移次数）。
5. **内存有界**：每个订阅的广播队列上限 `QUEUE_LIMIT` 行；已经追平的订阅
   （真正的慢消费者）才施加背压，而不是无限缓存。归档大小与内存占用无关
   （50 万行 / 22 MB 实测峰值 RSS 约 30 MB）。

## 网页功能

- 输入车号（可选带上下限）发起任意多笔查询。
- “样例扫描放慢”滑块（0–200 ms/行）实时调整共享读取速度，便于观察中途
  加查与补齐过程。
- 顶部展示归档统计：共享读取行数、补查重读行数、归档实读合计、已读游标等。
- 每笔查询展示越界次数、最早 20 条明细、补齐/共享行数，并可单独撤销。
- “重置演示”清空查询并让读取器回到归档开头。

## 归档统计口径

- `physical_rows`：共享读取器物理读取的数据行数（正常为归档总行数）。
- `replay_rows`：中途加入的查询为补齐前缀而重读的行数。
- 归档实读合计 = `physical_rows + replay_rows`。

## 开发与测试

```bash
# Python 3.11，演示环境用的是 Flask 3
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt pytest
python -m pytest tests -q
```

重新生成内置样例（确定性，随机种子固定）：

```bash
python3 -I tools/generate_sample.py --rows 4000
```

## 目录

```
app/archive.py    共享读取器、订阅、归档统计
app/query.py      查询定义、越界判定、结果聚合、撤销
app/demo.py       进程级演示状态（一个读取器 + 多笔查询）
app/__init__.py   Flask 应用与 JSON API
app/templates/    页面模板
app/static/       样式与前端逻辑
app/data/         内置只读样例归档
tests/            单元测试 + API 端到端测试
tools/            样例归档生成器
Dockerfile / docker-compose.yml
```
