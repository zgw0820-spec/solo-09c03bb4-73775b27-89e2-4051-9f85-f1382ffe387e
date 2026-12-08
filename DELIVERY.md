# 交付报告：Modbus TCP 合读网关（新增"可延后读 / 写提前"特性）

日期：2026-12-08　工作目录：`/workspace`　分支：`main`（基线提交 `3e3ebc1`，本次改动均在工作区，未提交）

---

## 一、本次需求与实现对照

需求原话："控制台下发温控设定值时，尽量少等无关点位的轮询。给 Modbus TCP 网关加可选配置，按 Unit ID 指定可延后读的寄存器范围，默认沿用原写屏障。"

| 需求要点 | 实现位置 | 落实方式 |
| --- | --- | --- |
| 可选配置，按 Unit ID 指定可延后寄存器范围，默认沿用原写屏障 | `app/gateway.py` `parse_defer_ranges`、`CoalescingScheduler.defer_ranges`；环境变量 `GATEWAY_DEFER_READ_RANGES` | 语法 `unit:lo-hi,lo-hi;unit:lo-hi`；空串（默认）解析为 `{}`，特性关闭，走原 `_handle_read_batch` 路径，原 50 项断言零改动通过 |
| 短窗内收到 FC06，先到 FC03 须**同站、整段在配置范围、避开写入地址**才让行 | `CoalescingScheduler.is_deferrable` / `classify_batch` | 三条件 AND：Unit 相同；读闭区间 `[addr, addr+qty-1]` 整体被该 Unit 某个配置闭区间包含；写地址不在读区间内。任一不满足即判为写前必读 |
| 能搭上必要读的同一次合读就一起取数，其余给写让行 | `_classify_components` + `_handle_component_batch` | 先对**整批**规划合读组件（重叠/相邻合并、≤125 切块规则不变），再按组件成员构成分类：含必读成员的组件写前派发，组件内延后读以 `hitchhiker_seqs` 标记"搭车"；全延后组件留到写后 |
| 合读报 0x02 时，写前只拆必须先完成的请求 | `_handle_component`（`pre_barrier=True` 分支） | 写前合读回 `02`：仅对非 held 的必读成员 `_split_retry`；搭车的延后成员通过返回值上交主循环，写应答后随写后批次重新合读/拆读，确实非法的仍回 `02` |
| 网关回送写结果或异常后，补齐延后的读，再继续处理队列 | `CoalescingScheduler._run` | 顺序固定为：写前必读组件（含搭车）→ `_handle_write`（回 FC06 应答或异常）→ `deferred_read_dispatch` → 写后补齐批 → 回到队列取下一请求 |
| 上游同一时间只处理一笔，回包带原事务号 | `ModbusTcpClient._lock` 串行 + `send_response` 用下游原始 TID | 未改动该机制；新增路径同样只经过串行上游客户端，裸帧自定义 TID（如 `0xA001..0xA004`）实测原样回带 |
| Docker Compose 启动，附 FastAPI 请求，能从读数和从站实收顺序核对写提前及非法地址拆读 | `docker-compose.yml`、`app/api.py` `/trial/defer-demo`、`app/trial.py` `DEFER_DEMO_OPERATIONS` | compose 网关服务默认带 `GATEWAY_DEFER_READ_RANGES="1:40-59,80-99"`；端点自动配置从站非法区 48–51，返回客户端读数、期望/实收从站序列、10 项自动核对 |

### 关键设计决策

1. **分类在原始请求上做，合读组件只沿用分类。** 初版曾在合并后的大区间上重新调用 `is_deferrable`，导致"必读 N2 [60,64) + 延后 H1 [56,60)"合并后 N2 因部分落出范围被误判延后、整个组件被推迟。改为 `classify_batch` 按原始请求三条件分类，`plan_read_components` 之后用 seq 集合沿用，合并不改变任何成员的必读/延后属性。
2. **配置区间只在相交时合并，相邻保持独立。** 初版把相邻段（如 40–59 与 60–79）也并成一段，会把配置上刻意分开的范围意外扩大；`parse_defer_ranges` 现仅在 `lo <= 上一段 hi` 时合并。
3. **写前 02 的搭车成员必须显式回收，否则丢响应。** 自测探针发现：写前合读 02 后若只拆必读，搭车的延后成员会被静默丢弃，客户端超时。`_handle_component` 现返回待补齐成员列表，主循环在写后并入补齐批，杜绝请求丢失。

### 新增/变更的可观测事件

- `defer_read_classification`：屏障写的 seq/addr/unit、`required_seqs`、`deferred_seqs` 及各延后读区间；
- `deferred_read_dispatch`：写应答后开始补齐，含 `post_barrier_member_seqs`；
- `read_batch` 增加 `phase`（`pre_barrier`/`post_barrier`/`normal`）、`barrier_seq`、`held_deferred_seqs`；
- `coalesced_upstream_read` 增加 `hitchhiker_seqs`；
- `coalesce_illegal_address_split` 增加 `pre_barrier`、`split_now_seqs`（写前实拆）、`split_held_seqs`（写后再拆）；
- `gateway_start` 与 `GET /health` 带 `defer_read_ranges` / `defer_read_enabled`。

---

## 二、实测结果（本环境真实执行）

### 1. 环境

- Linux 7.0.0-42-generic，Python **3.11.2**；**无 Docker**（无 `docker` 命令、无 `/var/run/docker.sock`），compose 文件已用 PyYAML 解析校验（两服务、端口、healthcheck、新环境变量结构正确）。
- 本机无 pip/venv，通过 `get-pip.py --user --break-system-packages` 安装 FastAPI 0.165.2 / uvicorn 0.56.0（满足 `requirements.txt`）。Modbus 协议栈、网关、从站全程仅用标准库。
- 以与 compose 等价的两个真实进程验证：从站 `python -m app.slave`（Modbus 15050 + 管理 HTTP 18081）；网关 `uvicorn app.api:app`（API 18000 + Modbus 15020，`GATEWAY_DEFER_READ_RANGES="1:40-59,80-99"`）。

### 2. 自测结果

| 套件 | 结果 | 存档 |
| --- | --- | --- |
| 进程内自测 `selftest.py inproc`（备用端口 16050/16020/16021，避免与运行栈冲突） | **81 passed / 0 failed** | `docs/selftest-inproc.log` |
| HTTP 黑盒 `selftest.py http`（对真实 uvicorn+从站栈） | **21 passed / 0 failed** | `docs/selftest-http.log` |
| `bash scripts/check.sh`（编译+inproc） | 通过（81 项） | — |

新增覆盖（在原 50 项基线之上）：

- **T8a 延后让行 + 搭车**：D1[40,48)、D2[80,84) 可延后；N1[20,24) 必读；H1[56,60) 可延后与 N2[60,64) 必读相邻。从站实收为 `FC03 20/4 → FC03 56/8（H1 搭车）→ FC06 300（写提前）→ FC03 40/8 → FC03 80/4 → FC03 84/4`，写先于两个无关点位轮询；各客户端读数与原 TID 正确。
- **T8b 合读 02 写前只拆必读**：D1/D2/D3 延后 + N1 必读同属组件 [40,64)，从站非法区 48–51。实收 `FC03 40/24（02）→ FC03 60/4（写前只拆 N1，成功）→ FC06 300 → FC03 40/20（写后重新合读仍 02）→ 拆 40/8（ok）、48/4（02）、52/8（ok）→ 写后到达读`。事件 `split_now_seqs=[10]`、`split_held_seqs=[7,8,9]`、`pre_barrier=true`。
- **T8c 三条件判定**：同站+整段在范围+不覆盖写地址→可延后；跨 Unit、覆盖写地址、部分落出范围、完全不在范围→不可延后；Unit 2 自己的范围对 Unit 2 的写独立生效。
- **T8d 默认关闭**：不带 defer 配置的网关，窗内所有读仍先于写（原屏障），无任何 `defer_read_classification` 事件。
- **T8.0 配置解析**：多 Unit 多区间解析、相交合并、相邻段独立、空配置关闭。
- **H7 黑盒**：`POST /trial/defer-demo` 10 项核对全 true（含 `write_advanced_before_deferred`、`slave_sequence_matches`），网关事件序列与从站实收逐条相等。

### 3. 写提前演示的端到端痕迹

`POST /trial/defer-demo`（存档 `docs/defer-trial-demo.json`、`docs/defer-slave-order.json`）客户端结果（原 TID 1..7 全部回带）：

| TID | 请求 | 结果 |
| --- | --- | --- |
| 1 | D1 读 40 qty8（延后） | 成功，写后取数 `[41..48]` |
| 2 | D2 读 48 qty4（延后，含非法 48–51） | 异常 `02`（写后拆读仍非法） |
| 3 | N1 读 20 qty4（必读，范围外） | 成功，写前取数 |
| 4 | H1 读 56 qty4（延后，搭车） | 成功，写前随 N2 合读取数 |
| 5 | N2 读 60 qty4（必读，与 H1 相邻） | 成功，写前合读 56/8 |
| 6 | W1 写 300=0x77AA | 成功，**先于 D1/D2 上游** |
| 7 | D3 读 80 qty4（写之后到达） | 成功，独立窗口 |

从站实收顺序（n=1..7）：`FC03 20/4 → FC03 56/8 → FC06 300 → FC03 40/12(02) → FC03 40/8(ok) → FC03 48/4(02) → FC03 80/4(ok)`，与端点 `expected_slave_sequence` 精确一致。裸帧另测 TID `0xA001..0xA004` 全部原样回带。

### 4. 开发中由自测暴露并修复的真实缺陷

1. 合并后大区间上重判可延后，导致搭车组件被整体推迟——改为原始请求分类、组件沿用 seq 集合；
2. 配置相邻区间被过度合并——改为仅相交合并；
3. 写前 02 拆读后搭车的延后成员丢响应、客户端超时——`_handle_component` 返回待补齐成员，主循环写后回收；
4. 测试期望误把分属屏障两侧窗口的读预期为同次合读、误选落在延后范围内的"必读"地址——按真实调度语义修正用例。

---

## 三、未完成项 / 已知限制

1. **未在本机执行 Docker 构建/Compose 启动**：环境无 Docker 运行时。已用同版本 Python 真实进程跑通两个入口与全部 81+21 项断言，compose YAML 通过结构校验；容器内 `docker build` 与 `slave` 服务名 DNS 连通未实跑，评审环境执行 `docker compose up --build` 即可端到端复核。
2. **可延后判定基于静态配置区间**：配置变更需重启网关（环境变量）；未提供运行时热更新接口（从站侧非法区间仍可经管理 HTTP 动态改）。
3. **延后读在写后仍按合读/拆读既有规则处理**：若写后补齐批再次合读报 02，会再走一次全量拆读（T8b 实测的两阶段 02），功能正确但延后批的上游调用次数可能多于"逐个直读"；当前优先保证正确性与顺序可核对。
4. **合读窗口时延权衡、上游严格串行、无认证/TLS、仅转发 FC03/06** 等基线限制不变（见基线 DELIVERY.md），本次未放宽。
5. **未提交 git**：按约定未在明确要求前创建 commit；全部改动在 `main` 工作区。

---

## 四、结论

需求的每个分句均已落地并经实测：可选、按 Unit ID、默认关闭的可延后读配置；短窗 FC06 下"同站 + 整段在范围 + 避开写地址"三条件让行；必读搭车同次合读、其余给写让行；合读 02 写前只拆必读、写后补齐延后；写应答/异常后再补读并继续队列；上游串行一笔、回包原 TID。inproc 81 项与 HTTP 黑盒 21 项断言全部通过，从站实收顺序与网关派发序列逐条相等，写提前与非法地址拆读均可由 FastAPI 请求和 `/slave/order` 直接核对。唯一未在本沙箱完成的是 Docker 实际构建运行（环境无 Docker）。
