# lab.test 主从权威 DNS（Python / FastAPI / SQLite）

网络管理员批量更新 `lab.test` 仪器地址、并把 `bench.lab.test` 等子域**委派**给设备自有
DNS 管理的最小可用主从权威 DNS：

- **主节点**（`dnslab/master_app.py`）：通过 HTTP API（Swagger UI 在 `/docs`）维护
  A 记录全集与子域**委派**；每次发布（单条 A 增删改、整批替换、委派发布/替换/撤销）
  在**一个 SQLite 事务**内完成数据变更、SOA 序列号递增（从 1 开始每次 +1）、
  并落一份带 SHA-256 校验和的**不可变快照**。
- **从节点**（`dnslab/slave_app.py`）：经 HTTP 从主节点拉取整份快照，校验通过且序列号
  严格更新后才生效；以 UDP 回答 `A` / `SOA` 查询，对域内不存在的名字回答 `NXDOMAIN`
  （authority 带本版 SOA），域外查询 `REFUSED`；对**委派切点及其以下**的名字返回
  非 AA 的 **NS 转介**（authority 为切点 NS，additional 为同版 IPv4 glue），
  绝不用父区 A 记录或 NXDOMAIN 作答。

## 子域委派（以 bench.lab.test 为例）

委派在切点（zone cut）发布三类数据，全部进入同一个快照版本：

1. **切点**：被委派的子域名（必须是区的真子名，不能是 apex `lab.test`）；
2. **子域 NS 主机**：一条或多条 NS RDATA；至少一条必须是切点区内（in-bailiwick）主机名；
3. **IPv4 glue**：每条 in-bailiwick NS 主机必须且只能有一条对应 A glue；
   区外 NS（如 `ns2.example.org`）不需要也不允许 glue。

### 冲突约束（事务内强校验，单条增改与整批替换都无法绕过）

- 切点上或切点下已存在普通 A 记录时，委派发布返回 `409`，序列号不变；
- 委派生效后，对切点本身或其下任何名字的 A 单条写入返回 `409`；
- 整批替换（`POST /records/bulk`）只要包含切点上/下的名字，整批拒绝、旧版保留；
- 相互嵌套的委派（切点包含或被包含于已有切点）返回 `409`；
- 缺少 in-bailiwick glue、glue 主机重复、glue 与 NS 不匹配等返回 `400`；
- 任何校验/写入失败都在提交前回滚，**不产生新版本，现役版本不受影响**。

### 从节点行为（同步后）

| 查询 | 应答 |
|---|---|
| `bench.lab.test` A / NS / SOA | NOERROR、`AA=0`、answer 为空；authority 两条 NS；additional 一条 glue A |
| `*.bench.lab.test` 任意层级 | 同上，统一转介到切点 NS（无父区 A、无 NXDOMAIN） |
| 父区其他名字（如 `host1.lab.test`） | 照常权威 AA 应答 |
| 父区不存在的名字 | NXDOMAIN，authority 为本版 SOA |
| 撤销委派后再查切点 | 回到普通父区语义（NXDOMAIN，或重新写入 A 后正常应答） |

转介的 NS、glue 与应答中可能出现的 SOA 全部取自同一个不可变 `ZoneData` 对象，
因此发布/撤销与同步交错时，客户端看到的永远是一个完整版本，不会出现
“NS 是新版、glue/SOA 是旧版”的混合状态。

### 旧格式快照兼容

没有 `delegations` 字段的旧版快照仍可同步：从节点按空委派集处理，
校验和按主节点实际签名的字段计算；同步后行为与升级前完全一致。

## 一致性保证

| 场景 | 行为 |
|---|---|
| 发布与拉取交错 | 快照是主节点单事务读出的不可变版本；从节点要么整体应用某版本，要么不应用 |
| 并发同步 | 从节点同步串行化；应用前在锁内复查序列号，最终版本一定是见过的最大序列号 |
| 中途断流 / 数据被改 | 传输中断 → 拉取报错；SHA-256 校验失败或结构/冲突校验失败 → 拒绝；现役版本不受影响 |
| 迟到旧版 | 序列号 ≤ 现役版本的一律拒绝（`applied: false`），不会覆盖新版 |
| 记录、委派与 SOA 同版 | 每条应答都由同一个不可变 `ZoneData` 对象生成，A/NS/glue/SOA 同属一版 |
| 主节点失联 | 从节点继续用最后一次成功同步的版本应答；`/sync` 报 502 但不影响应答 |
| 从节点重启 | 启动时从 SQLite 恢复最后成功版本（含委派），无需先同步即可应答 |
| 初次同步失败 | 没有任何版本时回答 `SERVFAIL`（不可用），绝不凭空应答 |

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
```

- 主节点 API / 文档： http://localhost:8000/docs
- 从节点 API / 文档： http://localhost:8001/docs
- 从节点 DNS（UDP）： `dig @127.0.0.1 -p 5353 host1.lab.test A`

从节点数据在命名卷 `slave-data` 中，`docker compose restart slave` 后仍用最后版本应答。

### 本地（无 Docker）

```bash
pip install -r requirements.txt
MASTER_DB=/tmp/master.db uvicorn dnslab.master_app:app --port 8000 &
SLAVE_DB=/tmp/slave.db MASTER_URL=http://127.0.0.1:8000 DNS_PORT=5353 \
  uvicorn dnslab.slave_app:app --port 8001 &
```

## 使用（均可在 `/docs` 中操作）

```bash
# 批量发布仪器地址（一次事务、一个新序列号）
curl -X POST http://localhost:8000/records/bulk -H 'Content-Type: application/json' -d '{
  "records": [
    {"name": "host1.lab.test", "ip": "10.0.0.1"},
    {"name": "host2.lab.test", "ip": "10.0.0.2", "ttl": 60}
  ]}'

# 单条增改 / 删除
curl -X PUT  http://localhost:8000/records/host3.lab.test -H 'Content-Type: application/json' -d '{"ip": "10.0.0.3"}'
curl -X DELETE http://localhost:8000/records/host2.lab.test

# 发布 bench.lab.test 子域委派（切点 + NS + IPv4 glue，一次事务一个新版本）
curl -X PUT http://localhost:8000/delegations/bench.lab.test \
  -H 'Content-Type: application/json' -d '{
    "ns": ["ns1.bench.lab.test", "ns2.example.org"],
    "glue": [{"name": "ns1.bench.lab.test", "ip": "10.9.0.1", "ttl": 600}]}'

# 查看 / 替换 / 撤销委派
curl http://localhost:8000/delegations
curl -X PUT http://localhost:8000/delegations/bench.lab.test \
  -H 'Content-Type: application/json' -d '{
    "ns": ["ns1.bench.lab.test"],
    "glue": [{"name": "ns1.bench.lab.test", "ip": "10.9.0.2"}]}'
curl -X DELETE http://localhost:8000/delegations/bench.lab.test

# 从节点同步，然后用 UDP 查询演示转介
curl -X POST http://localhost:8001/sync -H 'Content-Type: application/json' -d '{}'
dig @127.0.0.1 -p 5353 bench.lab.test A            # NS 转介 + glue，AA=0
dig @127.0.0.1 -p 5353 device.bench.lab.test A    # 切点以下同样转介
dig @127.0.0.1 -p 5353 host1.lab.test A           # 父区其他名字照常 AA 应答

# 查看主节点现役序列号 / 版本列表 / 完整快照
curl http://localhost:8000/zone/serial
curl http://localhost:8000/zone/versions
curl http://localhost:8000/zone/snapshot

# 从节点：现役序列号、同步状态、现役版本（含 delegations）
curl http://localhost:8001/status
curl http://localhost:8001/zone
```

`POST /sync` 可选参数：`{"serial": N}` 拉取指定历史版本（主节点保留最近
`KEEP_VERSIONS=100` 版，主要用于测试迟到旧版）；`{"url": ...}` 覆盖快照来源。
设 `SYNC_INTERVAL=秒数` 可让从节点周期自动同步（默认 0，仅手动）。

## 自测

```bash
python tests/selftest.py    # 需要已安装 requirements.txt
```

脚本拉起真实主从进程，覆盖（共 89 项检查）：初次同步失败报不可用、发布/同步/应答、
批量更新原子切换、迟到旧版拒绝、断流与校验和损坏、并发发布+同步交错、主节点失联、
从节点重启、新从节点+主失联、`/docs` 可用性，以及委派专项：

- 冲突：切点/切点下 A 与委派互斥（单条 PUT、整批 bulk、嵌套委派、apex 委派、缺 glue）；
- 失败保留旧版：所有 4xx 都不递增序列号；
- 转介：切点及任意下层名字的 A/NS/SOA 查询都返回同版 NS + glue、`AA=0`，
  父区 A / NXDOMAIN 语义不变；
- 替换与撤销：替换后 glue 随版本切换，撤销后切点回到 NXDOMAIN 且 A 可重新写入；
- 交错同步：委派反复替换与 A 写入、从节点持续同步期间，探测转介内容、glue、
  apex/NXDOMAIN 两处 SOA 序列号始终来自同一完整版本，序列号单调、最终收敛；
- 旧格式快照：无 `delegations` 字段的快照可正常同步并按空委派集应答；
- 防篡改：重新签名但结构违规（A 与委派冲突）的快照、校验和错误的快照均被拒绝。

## 目录

```
dnslab/dnsproto.py    最小 DNS 线格式编解码与应答逻辑（含 NS / additional / 转介，仅标准库）
dnslab/master_app.py  主节点 FastAPI 应用（A 记录 + 委派管理、版本快照）
dnslab/slave_app.py   从节点 FastAPI 应用 + UDP DNS 服务
tests/selftest.py     端到端自测
Dockerfile / docker-compose.yml
```

## 已知限制

- 仅 UDP、仅 `A`/`NS`/`SOA`/`ANY` 查询；不支持 TCP、EDNS、IXFR/AXFR、DNSSEC、NOTIFY。
- NS RDATA 的 TTL 固定取区默认值（`DEFAULT_TTL=300`），glue 的 TTL 可单独指定。
- 序列号比较用简单“严格大于”（本系统序列号从 1 单调 +1，未实现 RFC 1982 回绕比较）。
- 快照为全量传输，适合 lab 规模；超大区域需增量机制。
- 从节点应用快照时的 SQLite 写入在事件循环内完成，记录数极大时会短暂阻塞循环（lab 规模无感）。
- 主节点 `/debug/snapshot/truncated`、`/debug/snapshot/corrupt` 仅用于故障注入测试，生产应移除。
