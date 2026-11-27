# 网关固件 A/B 分批传输 · 多轮次回收本地演练（FastAPI + SQLite）

慢链路场景的本地模拟：固件按页分批传（每页 **256B**、最多 **16 页 / 4096B**、A/B/目标镜像等长），
通过“备用区同页沿用 + 原页 / `XOR+zlib` 差分”压缩传输，受 **累计传输正文字节上限** 与
**设备基页读取次数上限** 两项预算约束；支持单步传写、断点续装、整区 SHA-256 校验门、
试启动确认与“未确认再重启即回退旧区”。

多轮演练场景下，值班员可随时在 `/docs` **重新初始化开启新一轮**：初始化不扫描、不删除旧轮的
会话/计划页/启动日志，也不等待回收；旧轮封存后由**后台分批回收器**逐条清理
（每批三类记录访问合计 ≤ **128**），可暂停/继续，回收进度全部落 SQLite，进程重启自动接续。

- API 文档（Swagger UI）：<http://127.0.0.1:8000/docs>
- 全部状态（轮次、分区字节、会话、逐页进度、启动事件、回收游标）落 SQLite，**服务进程重启不丢进度**。
- 无外部服务，仅依赖 `fastapi` + `uvicorn`。

---

## 1. 快速开始

### 方式 A：本地虚拟环境

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt

# 默认 SQLite: data/gateway.db（可用 DB_PATH / GATEWAY_DB_PATH 覆盖）
.venv/bin/uvicorn app.main:app --host 0.0.0.0 --port 8000
```

打开 <http://127.0.0.1:8000/docs>：

1. `POST /api/admin/init`：直接用示例 body `{"pages": 8, "seed": 7}` 初始化**新一轮** A/B，
   默认 **从新 A 区启动**；也可传 `image_a_hex` / `image_b_hex`（hex 或 `base64:` 前缀）自定义等长镜像。
2. `GET /demo/plan-request`：按**当前轮**分区生成一个同时包含 `same / raw / xor_zlib` 页的目标，
   返回可直接粘贴给 `POST /api/installs/plan` 的 `request_body`。
3. `POST /api/installs/plan` → `POST /api/installs/current/step` 逐页传写。
4. `POST /api/boot/reboot` 模拟重启；`POST /api/boot/confirm` 确认试启动。
5. 再次 `POST /api/admin/init` 开新轮；`GET /api/admin/reclaim/status` 看回收，
   `POST /api/admin/reclaim/pause|resume|run-batch` 控制回收。

### 方式 B：Docker Compose

```bash
docker compose up --build
# 打开 http://127.0.0.1:8000/docs
```

`docker-compose.yml` 把 SQLite 放在命名卷 `gateway-data:/data`（容器内 `DB_PATH=/data/gateway.db`），
重建/重启容器后安装进度与回收进度仍在；`RECLAIM_INTERVAL_S` 控制后台回收轮询间隔。

---

## 2. 多轮次与旧轮分批回收（核心模型）

### 轮次（round）隔离

- 每次成功的 `POST /api/admin/init` 开启一个**新轮次**（round_id 自增）：旧轮仅按主键置 `sealed`，
  新轮写入全新 A/B 分区并默认确认 A 区。**初始化全程不扫描旧会话/计划页/启动日志，不等待回收**，
  响应毫秒级返回。
- 所有业务表（`partitions / sessions / plan_pages / boot_events`）都带 `round_id`；
  传写、确认、查询、启动日志一律按当前轮 `current_round_id` 过滤——**只认本轮的分区、安装状态与日志**。
  旧轮会话对业务接口返回 `404 SESSION_FROM_OTHER_ROUND`。
- 初始化失败（如非法镜像）在写库前的校验阶段即返回 422，事务不提交，**原轮安装可继续**。
- 进程重启后从 `current_round_id` 接续**最后一次成功初始化的轮次**，已提交的安装/确认进度原样保留。

### 后台分批回收（GC）

- 回收对象仅限 `sealed` 旧轮；当前 `active` 轮永不回收。回收顺序：先封先收（round_id 升序）。
- 每条旧记录**逐条访问**：按主键 `SELECT` 一次 + `DELETE` 一次，合计 2 次访问；
  一批内 `plan_pages`（经会话关联轮次）/ `sessions` / `boot_events` 三类记录的访问次数
  **合计不超过 128**（即一批最多处理 64 条）。
- 三类行清空后才删除该轮 `partitions` 分区块（单独计数，不占 128 逐条预算），轮次置 `reclaimed`。
- 后台 daemon 线程周期性触发一批（间隔 `RECLAIM_INTERVAL_S`，默认 0.5s）；
  可 `pause` 暂停 / `resume` 继续 / `run-batch` 同步手动收一批（手动批忽略暂停态，仍守 128 上限）。
  **暂停期间传写、试启动、再次初始化全部照常。**
- 游标、暂停态、累计批次数/实访问条数/删除行数/分区数、最近一批摘要全部落 `meta` 表；
  进程重启后按最后一次成功批次接续，不重复计数。
- 删除产生的 SQLite 空闲页进入 freelist，随后的新安装写入自动复用（状态接口暴露
  `freelist_pages / freelist_bytes`）。

### 回收接口

| 方法/路径 | 作用 |
| --- | --- |
| `GET  /api/admin/reclaim/status` | 暂停态、每批 128 上限、**累计实访问条数**、各待回收轮的三类行数、freelist 空间 |
| `POST /api/admin/reclaim/pause` | 暂停后台回收（业务不受影响） |
| `POST /api/admin/reclaim/resume` | 继续回收并立即唤醒工作线程 |
| `POST /api/admin/reclaim/run-batch` | 同步执行一批（忽略暂停，仍 ≤128 访问），返回本批访问/删除明细 |

### 旧 SQLite 卷直接续装（v0 → v1 自动迁移）

打开无 `round_id` 的历史卷时自动迁移：旧 `partitions/sessions/plan_pages/boot_events`
整体归入**轮次 1** 并保持 `active`，逐页进度、累计计量、启动事件与活动会话指针全部保留，
服务起来即可在原会话上 `step` 续装（`PRAGMA user_version` 防重复迁移）。

---

## 3. 端到端自动演练

`scripts/drill.py` 只用标准库，会自动拉起真实 uvicorn（含一次 `SIGKILL` 重启）并覆盖：
单轮升级全流程（拒绝路径/受理/断点续装/试启动/回退/确认/失败门）+
多轮次隔离 + 初始化失败不影响原安装 + 暂停期照常业务 + 每批 128 访问上限与跨批接续 +
freelist 复用 + 重启接续轮次与回收进度 + v0 旧卷迁移续装。

```bash
python3 scripts/drill.py
```

核心算法与存储/回收单测（不依赖网络/服务）：

```bash
python3 -m unittest discover -s tests -v
```

### 实测结果（本仓库交付前实跑）

- 单元测试：**17/17 通过**（镜像边界、hex/base64、XOR 还原、组合最优性穷举、16 页枚举性能、
  v0→v1 迁移、128 访问分批、暂停/继续、重启接续、freelist 复用）。
- 端到端演练：**133 项断言全部通过**（`ALL DRILL CHECKS PASSED (133 assertions)`），
  其中实测到的一组逐页方案：

```text
page  0: raw      256B reads=0 (raw=256, xor=18)
page  1: xor_zlib  12B reads=1 (raw=256, xor=12)
page  2: same       0B reads=0
page  3: raw      256B reads=0 (raw=256, xor=12)
page  4: raw      256B reads=0 (raw=256, xor=12)
page  5: raw      256B reads=0 (raw=256, xor=267)   # 随机页不可压缩，自动选 raw
```

回收实测（72 条旧记录 = 144 次访问，128/批）：

```text
batch 1: accesses=128 rows_deleted=64  (plan_pages=48 sessions=3 boot_events=13)
batch 2: accesses=16  rows_deleted=8   三类清空 -> partitions 回收，round=reclaimed
```

---

## 4. 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| 重新初始化不卡在旧记录清理 | `init` 只 `UPDATE rounds SET status='sealed'` + 插新轮 A/B；不 SELECT/DELETE 旧轮任何行，不等待 GC；响应不被回收阻塞 |
| 初始化不扫描旧会话/计划页/启动日志 | 封存仅按 `round_id` 主键更新；旧行由回收器后续按需逐条访问 |
| 初始化成功后从新 A 区启动 | 新轮写 A/B 分区，meta 重置 `confirmed_slot=A/boot_phase=normal`，落本轮 init 事件 |
| 传写/确认/查询只认本轮 | 所有查询带 `round_id=current_round_id`；旧轮会话 404，分区/日志接口只返回本轮行 |
| 初始化失败可继续原安装 | 镜像校验在事务前；任何异常回滚，`current_round_id` 与活动会话不变 |
| 可暂停/继续回收，暂停期照常传写/试启动/初始化 | `reclaim/pause`、`resume`；暂停态仅令 GC 空转，业务路径不读暂停标志 |
| 每批逐条访问合计最多 128，可查实访问条数与待回收 | 每条 SELECT+DELETE=2 访问，批预算 128；`reclaim/status` 给累计 accesses 与每轮三类 pending 行数 |
| 回收后空间供新安装使用 | 删除页入 SQLite freelist，状态接口暴露 freelist；新写入自动复用（演练断言空闲页不增长） |
| 旧 SQLite 卷可直接续装 | v0 schema 启动时自动迁移到轮次 1，进度/指针/日志保留 |
| 进程重启接续最后成功初始化轮次，保留已提交进度并继续回收 | `current_round_id` 与 GC 游标/累计统计在 meta；后台线程重启后自动接续 |
| docker compose 启动 | `Dockerfile`（python:3.11-slim + 健康检查）+ `docker-compose.yml`（命名卷 + 回收间隔环境变量） |

### 单轮启动状态机

```text
init → normal(confirmed=A)
          │ plan 受理
          ▼
      installing ◄──── 进程被杀/重启后从 SQLite 恢复（期间 reboot 仍启 A）
          │ 全部页 written/reused + SHA-256 OK
          ▼
       verified
          │ 下一次 reboot
          ▼
         trial(B，未确认)
          ├── confirm ──────────────► confirmed=B（normal）
          └── 再次 reboot（未确认）─► rollback → normal，confirmed 仍为 A
```

---

## 5. 主要 HTTP 接口

| 方法/路径 | 作用 |
| --- | --- |
| `POST /api/admin/init` | 开启新一轮（封存旧轮，新 A/B，默认从 A 启动） |
| `GET  /api/partitions[?include_hex=true]` / `GET /api/partitions/{A|B}` | 当前轮分区摘要/完整 hex |
| `POST /api/installs/plan` | 提交目标镜像 + 两项上限，规划并受理唯一安装 |
| `GET  /api/installs/current` / `GET /api/installs/{id}` | 会话与逐页进度（旧轮 id 返回 404） |
| `POST /api/installs/{id}/step` | 传写一页（`id=current` 可用） |
| `POST /api/installs/{id}/verify` | 重新做整区 SHA-256 校验 |
| `POST /api/installs/{id}/cancel` | 取消占用；已写页保留 |
| `POST /api/boot/reboot` | 模拟重启（按状态机选分区并返回摘要） |
| `POST /api/boot/confirm` | 确认当前试启动区为默认区 |
| `GET  /api/boot/state` / `GET  /api/boot/logs` | 当前轮启动状态 / 启动事件链 |
| `GET  /api/admin/reclaim/status` | 回收总览（实访问/待回收/暂停/freelist） |
| `POST /api/admin/reclaim/pause` / `resume` / `run-batch` | 回收控制 |
| `GET  /demo/plan-request` | 生成贴 `/docs` 即可用的演示请求体 |

计量口径：传输字节只计固件正文（raw=256/页，xor=zlib 正文长度，same=0），
JSON/base64 封装与 HTTP 开销不计；基页读取每个 `xor_zlib` 页计 1 次。
回收访问口径：每条旧记录主键 SELECT + DELETE 各 1 次，合计 2 次。

---

## 6. 目录结构

```text
app/
  firmware.py    # 纯算法：校验/XOR/zlib/摘要、代价模型、2^16 组合枚举
  storage.py     # SQLite schema v1、连接/meta 助手、v0->v1 自动迁移
  reclaim.py     # 分批回收引擎：128 访问预算、暂停/接续、freelist 统计
  schemas.py     # Pydantic 请求模型（/docs 示例）
  main.py        # FastAPI 路由、轮次隔离、安装/启动状态机、后台回收线程
scripts/
  drill.py       # 标准库端到端演练（133 项断言，含硬杀重启与旧卷迁移）
tests/
  test_firmware.py        # 核心算法单测
  test_storage_rounds.py  # v0->v1 迁移与轮次 schema 单测
  test_reclaim.py         # 回收引擎单测
Dockerfile
docker-compose.yml
requirements.txt
```

---

## 7. 待完成项 / 已知限制（如实说明）

1. **Docker 未在本交付环境实跑**：该沙箱内没有 `docker`/`podman` CLI 也没有 daemon/socket，
   因此只完成了 `docker-compose.yml` 的配置与本地 uvicorn 全流程实跑；
   `docker compose up --build` 的镜像构建/卷持久化需在有 Docker 的环境最终确认。
2. **设备端是服务内模拟器**：XOR 还原、基页读取计数、写页都在同一 FastAPI 进程内完成，
   没有独立真实网关客户端 / 串口或 OTA 协议；未模拟真实字节链路时延。
3. **并发模型面向本地演练**：进程内 `RLock` 保证“一次一版”和 read-modify-write 一致性
   （后台回收与业务共用该锁，批次内单事务），适合单 uvicorn worker；
   多 worker/多副本需改成 SQLite 事务级互斥或外部锁。
4. **回收不做 VACUUM**：删除页只进入 SQLite freelist 供复用，数据库文件不主动缩小
   （VACUUM 会产生全库锁，与“初始化不被回收阻塞”的目标冲突）。
5. **无鉴权 / 无 HTTPS / 无多租户**：`/api/admin/init` 与回收接口可重置/清理数据，仅限本地演练。
6. **镜像模型封顶 16×256B**：目标镜像整体经 JSON/hex 提交（≤4KB），未实现更大固件的分片对象存储；
   页序要求按 index 顺序传写（乱序返回 `PAGE_ORDER_MISMATCH`）。
7. 尚未提供 Prometheus 指标 / 文件日志，启动事件与回收进度只查 SQLite。
