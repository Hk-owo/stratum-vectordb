# Stratum 脚本目录

本目录是 Stratum 的**操作入口**：构建、启动、Docker 集群编排、集成测试，以及一套面向
运维的 REST 命令行。日常使用不需要读代码；需要原理时，各脚本头部注释与本文档都写了
「为什么这么设计」。

## 目录导览

| 脚本 | 用途 | 典型用法 |
|---|---|---|
| `cluster.sh` | Docker 集群编排（单层 / 两层一个入口） | `scripts/cluster.sh --topology two-tier up` |
| `gateway.sh` | 本地入口：服务站 + 控制台（+ 可选数据库三件套） | `scripts/gateway.sh --with-db` |
| `update-all.sh` | 全量更新：Go 二进制 + 前端 + 可选 docker 集群 + 重启 | `scripts/update-all.sh --two-tier 3` |
| `t4-integration.sh` | 跑 T4 Docker 集群集成套件 | `scripts/t4-integration.sh -r 'TestT4_Await'` |
| `latency-baseline.sh` | 重复测量建基线：查询延迟跑 N 轮，报告分布与「多少轮才分得开」 | `scripts/latency-baseline.sh -n 20` |
| `ops/gen-config.py` | 生成/调整节点 YAML 配置（含两层拓扑） | `scripts/ops/gen-config.py --role storage …` |

> 日常 CLI 运维已统一收口至 `cmd/stratumctl`（`make build-cli` 构建 `run/bin/stratumctl`，直连服务站 gRPC，支持本地幂等写记录与版本不可变查询缓存）。

> 架构：控制台（`stratum-gateway`）只连**服务站**（`stratum-router`），服务站负责 leader
> 发现、写转发与读均衡；控制台不需要知道集群拓扑。数据库三件套（vecstore / embed /
> stratum）由控制台的「运维」页或 `/ops/*` 接口启停。

## 一、快速开始

```bash
# 单机全套（vecstore + mock-embed + stratum + 服务站 + 控制台），Ctrl+C 全停
scripts/gateway.sh --with-db            # 浏览器打开 http://localhost:8081

# 只起服务站 + 控制台（数据库三件套自己管，或在「运维」页里启停）
scripts/gateway.sh

# 3 节点单层 Docker 集群（宿主 vecstore，节点数据 bind mount 到 /var/lib/stratum/nodeN）
scripts/cluster.sh up 3 --with-embed

# 两层 Docker 集群（控制组 3 + 存储组 3，每个容器自带 vecstore）
scripts/cluster.sh --topology two-tier build
scripts/cluster.sh --topology two-tier up
```

## 二、`cluster.sh` —— Docker 集群编排

两种拓扑由**同一个脚本**执行，用 `--topology` 区分。这也是控制台「运维」页驱动集群的
方式：`cmd/stratum-gateway` 转调的就是这个脚本，参数形状与本文一致。

### 拓扑

| | `--topology single`（默认） | `--topology two-tier` |
|---|---|---|
| 节点 | N 个同构节点，`role=all` | 控制组 N（`role=control`，零数据层）+ 存储组 M（`role=storage`，不参与选举） |
| vecstore | **宿主进程** `:710N`（每节点一个） | 每个容器**自带**（`127.0.0.1:7100`） |
| 节点数据 | bind mount 到宿主 `/var/lib/stratum/nodeN` | Docker 命名卷 `stratum-controlN-data` / `stratum-storage-containerN-data` |
| 镜像 | `stratum-node:latest`（`Dockerfile`） | `stratum-storage:latest`（`Dockerfile.storage`，含 C++ vecstore 与它的库） |
| 节点 id | `1..N` | 控制 `1..N`，存储 `11..1M`（两段不能重叠） |
| 端口 | gRPC `P+i-1`、raft `+1000`、metrics `+2000` | 只映射 gRPC：控制 `17000+i-1`、存储 `17100+i-1` |

存储 id 从 11 起是硬约定：它同时是 `storage.nodes` 的键，节点按自己的 `node_id` 在那张
表里解析自身地址（见 `scripts/cluster.sh` 的 `storage_id`）。控制台的 `/ops/docker/*`
也按这个 id 空间寻址（控制 1-N、存储 11-1M）。

### 命令

```bash
scripts/cluster.sh [--topology single|two-tier] <命令> [选项]

build                构建二进制与镜像；--only node|storage 可只建一半
init [N]             生成节点配置与网络（幂等，不启动）
up [N]               init + 启动（幂等；两层不接位置参数，节点数用选项给）
update [N]           重编 → 重建镜像 → --force 重建容器（数据卷保留）
start|stop|restart [id...]   单个/一批节点（缺省全部）
status               集群状态；--json 输出控制台读的那种机器可读形态
logs [id] [--lines N] [-f]
down                 停止并删除容器（保留数据卷）
clean                连数据卷/网络/配置一起删（不可逆）
embed start|stop|status      可选依赖 mock-embed 容器
vecstore start|stop|status   单层拓扑的宿主 vecstore（:710N；两层下会说明它不需要）
station up|down|status|logs  服务站（宿主进程）
```

常用选项：`--nodes N`、`--control-nodes N`、`--storage-nodes N`、`--base-port P`、
`--control-base-port P`、`--storage-base-port P`、`--network N`、`--image IMG`、
`--force`、`--with-embed` / `--no-embed`、`--with-station`、`--json`。

环境变量：`STRATUM_CONTROL_COUNT`、`STRATUM_STORAGE_COUNT`、`STRATUM_CONTROL_BASE_PORT`、
`STRATUM_STORAGE_BASE_PORT`、`STRATUM_STATION_ADDR`、`STRATUM_REQUIRE_AUTH`、
`STRATUM_STATION_SECRET`、`STRATUM_STATION_TOKENS`、`STRATUM_RAFT_MAX_LOG_LENGTH`、
`LAG_CATCHUP_MIN_LAG` / `LAG_CATCHUP_JITTER_MS` / `LAG_CATCHUP_MAX_KBS`、`LOG_LEVEL`。

### 两层拓扑的几个要点

- **`require_authenticated: true` 是默认**：节点只服务带服务站信任标记的调用，
  也就是说客户端只能经服务站进来（§9.3(5)）。要直连节点端口（例如自带的测试 harness），
  用 `STRATUM_REQUIRE_AUTH=false`。
- **信任标记现在是签名的**：`init`/`up` 会在 `run/station-secret` 生成（或复用）一个共享密钥，
  写进每个节点配置的 `node.station_secret`，服务站以 `-station-secret` 用同一份签名。
  节点校验的是 HMAC，所以「带一个 `1`」不再能冒充服务站（`docs/参考/code-review-2026-09-24.md` H4）。
  直连节点端口的工具/测试要拿到同一份密钥（`STRATUM_STATION_SECRET`，或读那个文件）。
  **两半必须一起配**：只有节点有密钥、服务站没有时，节点会拒掉全部转发——这是安全失败，
  但集群会不可用，日志里是 `unauthenticated`。
- **凭据表默认生成并启用**：`run/tokens.yaml` 里有一条 `kb_ids: ["*"]` 的凭据（明文在
  `run/console-token`），服务站以 `-tokens` 加载它。所以经服务站的调用要带
  `Authorization: Bearer $(cat run/console-token)`；控制台不用带——网关启动时用
  `-station-token` 注入（H3）。不需要鉴权就删掉该文件，或指向自己的表：
  `STRATUM_STATION_TOKENS=/path/to/tokens.yaml`。
- **`up` 会一并启动 mock-embed 容器**：生成的配置把 embed 指向
  `http://stratum-embed:8080`，少了它每次写入都会以 `lookup stratum-embed` 失败——
  这个 DNS 错误只说症状不说原因，所以默认起它（`--no-embed` 用于自带 embed 服务的场景）。
- **服务站**（`station` 子命令）是宿主进程，不是容器：`down` 会显式停它，否则下次 `up`
  会留下一个服务于「已被重建过的集群」的孤儿。`--with-station` 可让 `up` 顺手拉起它。
- 存储侧生成的配置里 `gc_enabled: true` + `gc_sweep_interval_ms: 5000` +
  `append_max_dead_ratio: 0.95` 是**测试夹具**取值（见脚本内注释）：生产值需要另行决定。
- **宿主 vecstore 只被允许碰节点的索引目录**：单层拓扑下它由 `vecstore start` 以
  `--index_dir="$VECSTORE_INDEX_ROOT/nodeN/index"`（`STRATUM_VECSTORE_INDEX_ROOT` 可覆盖，
  默认 `/var/lib/stratum`）启动，容器的存储半边同理（`STRATUM_VECSTORE_INDEX_DIR`，默认
  由该容器的 `storage.data_dir` + `/index` 推出）。vecstore 的 `Save`/`Load` 等 RPC 直接用
  调用方给的路径，没有这道闸门就是"能连端口就能读写任意文件"
  （`docs/参考/code-review-2026-09-24.md` M4）。
- 根必须收到 **`<data_dir>/index`** 这一层，不能是它的父目录：`<data_dir>` 下面还躺着
  RocksDB（`vecstore_rocksdb/` 或节点目录本身）与文档/元数据存储，而 `Save` 是带 rename
  的整文件替换 —— 一次 `Save(<data>/vecstore_rocksdb/CURRENT)` 就把引擎文件换成索引字节，
  库再也打不开（`docs/参考/code-review-2026-10-18.md` C3）。vecstore 另有第二道锁：启动时传入
  的 `rocksdb_path` 被列为**排除根**，落在它下面的路径即使匹配允许根也会被拒。

## 三、`gateway.sh` —— 本地入口（服务站 + 控制台）

```bash
scripts/gateway.sh [up] [选项]                  # 默认命令 up
scripts/gateway.sh stop                         # 停止控制台、本脚本拉起的服务站、容器形态的控制台
scripts/gateway.sh status                       # 控制台 / 服务站 / 数据库三件套
scripts/gateway.sh logs [gateway|router|vecstore|embed|stratum] [--lines N] [-f]
scripts/gateway.sh build [--no-frontend]        # 强制重建控制台与服务站（默认也重建前端）
scripts/gateway.sh db <start|stop|restart|status>   # 经 /ops 管理数据库三件套
scripts/gateway.sh router <up|stop|status|logs>     # 只操作服务站
```

`up` 的模式：

| 选项 | 作用 |
|---|---|
| （无） | 自动判断：`run/console.yaml` 有 `docker` 段就按集群形态派生地址，否则单机 |
| `--single` | 服务站只连 `127.0.0.1:7000`（`STRATUM_GRPC_ADDR` 可覆盖） |
| `--cluster` | 服务站地址从 `run/console.yaml` 的 `docker` 段派生（控制组 17000+，两层再加存储组 17100+） |
| `--in-docker` | 控制台跑进集群容器网络（`stratum-net`）；服务站监听 `0.0.0.0:7009` |
| `--with-db` | 经 `/ops/start` 一并拉起数据库三件套；退出时经 `/ops/stop` 停掉 |
| `--detach` | 前台是默认（Ctrl+C 全停），加它则后台运行（`run/.gateway.pid`） |

环境变量：`STRATUM_HTTP_ADDR`、`STRATUM_ROUTER_ADDR`、`STRATUM_GRPC_ADDR`、
`STRATUM_STORAGE_NODES`、`STRATUM_HTTP_PORT`（`--in-docker` 的宿主端口）、
`STRATUM_IMAGE_TAG`、`STRATUM_NETWORK`、`STRATUM_VECSTORE_ADDR`（首次生成 `run/console.yaml` 用）。

几点说明：

- **`--with-db` 会补齐缺失的二进制**：`stratum`、`mock-embed`，以及 C++ 的
  `vecstore_server`（首次 cmake 构建较慢）。前端产物缺失时也会构建（`--no-frontend` 跳过）。
- **`--in-docker` 与 `--with-db` 不能同用**：数据库三件套是**宿主**进程，容器里的控制台
  管不到它们。`--in-docker` 解决的是另一件事——集群里 embed 的地址是容器名
  （`http://stratum-embed:8080`），宿主进程解析不了，只有把控制台放进同一个网络，
  `POST /api/query-text`（服务端 embed 的文本检索）才够得着它。
- **不会静默连错地址**：`run/console.yaml` 里没有 `docker` 段时按单机形态连接并说明；
  不会像以前那样在单机配置下悄悄去连 `17000-17002` 那些根本没起的端口。
- **服务站二进制过旧会自动重建**：`run/bin/stratum-router` 不认识 `-storage-nodes` 时
  直接重建——否则要么启动就报 `flag provided but not defined`，要么操作者把两层参数去掉，
  服务站退回「全部节点同址」的单层假设，读请求悄悄走错节点。
- **控制台默认只绑回环**（`STRATUM_HTTP_ADDR`，默认 `127.0.0.1:8081`）：`/ops` 能改启动参数、
  启停服务，把它挂到 `0.0.0.0` 就等于把运维接口对全网开放（`docs/参考/code-review-2026-09-24.md` H2）。
  要远程访问就显式设置该变量，并用网络边界或反向代理的另一层鉴权护住它。容器形态（`--in-docker`）
  在容器里绑 `0.0.0.0:8081`，由 `-p` 映射决定宿主侧的暴露面。
- **凭据与信任标记由脚本生成**（`run/station-secret`、`run/tokens.yaml`、`run/console-token`）：
  服务站以 `-tokens` + `-station-secret` 启动，控制台凭据由网关以 `-station-token` 注入。
  所以经服务站的调用要带 `Authorization: Bearer $(cat run/console-token)`，直连节点端口
  （`STRATUM_REQUIRE_AUTH=false` 之外的情况）的脚本要从 `run/station-secret` 取密钥签标记。
  换自己的凭据表：`STRATUM_STATION_TOKENS=/path/to/tokens.yaml`。

## 四、`update-all.sh` —— 全量更新

```bash
scripts/update-all.sh                  # Go 二进制 + 前端,并按原参数重启 gateway/router
scripts/update-all.sh --docker 3       # 再更新 3 节点单层集群(= cluster.sh update 3)
scripts/update-all.sh --two-tier 3     # 再更新两层集群(控制 3 + 存储 3)
scripts/update-all.sh --vecstore       # 额外(重)构建 C++ vecstore_server
scripts/update-all.sh --no-frontend    # 只构建 Go 侧
scripts/update-all.sh --no-restart     # 只构建,不重启
```

重启用的是进程的**原始启动参数**（从 `/proc/<pid>/cmdline` 读），所以之前是
`scripts/gateway.sh` 还是手工 `nohup` 起的都不影响。改完 `web/src` 记得让它重建前端，
否则控制台页面还是旧产物（gateway 的 `-static` 指向 `web/dist`）。

## 五、`t4-integration.sh` —— T4 集成套件

```bash
scripts/t4-integration.sh                       # 两层拓扑，整套（自动起集群）
scripts/t4-integration.sh -t all-in-one         # 换单层拓扑
scripts/t4-integration.sh -r 'TestT4_Await'     # 只跑匹配的用例
scripts/t4-integration.sh --no-up               # 集群已经起着，别再动它
scripts/t4-integration.sh --down                # 跑完把集群停掉（默认不停）
```

已知问题（2025-09 实测，未修）：**单层**拓扑下宿主 vecstore 的 `Save` 会失败
（节点日志 `index: Save RPC: ... Unexpected error in RPC handling`），于是没有版本能变成
READY，需要 READY 的用例会红。两层拓扑不受影响，CI 也因此只用两层。

## 六、运维 CLI（`stratumctl`）与配置生成（`ops/gen-config.py`）

日常业务与集群运维已收口到统一 Go CLI `cmd/stratumctl`（`make build-cli` 构建至 `./run/bin/stratumctl`，不会自动加入 `PATH`；下文示例可用 `./run/bin/stratumctl` 直接执行，或 `export PATH="$PWD/run/bin:$PATH"`）。CLI 直连服务站（`stratum-router`）gRPC，默认地址 `127.0.0.1:7009`，可用 `--addr` / `STRATUM_ADDR` / `~/.stratum/config.yaml` 指向目标服务站，`-o json` 输出机器可读 JSON。

> **凭据说明**：按快速开始运行 `scripts/gateway.sh` 时，服务站默认启用凭据表。本地默认环境请通过全局参数 `--token-file run/console-token`（或 `stratumctl config set token_file "$PWD/run/console-token"`）传入凭据；使用自定义凭据表时，请配置对应租户的 `--token` / `--token-file` 或环境变量 `STRATUM_TOKEN` / `STRATUM_TOKEN_FILE`。注意：`storage` 子命令（`StorageAdminService`）需要单独的 `storage_admin` 凭据，普通业务凭据会被服务站拒绝。

### 停止本地进程与容器

| 场景 | 用什么 |
|---|---|
| 控制台还能用，想干净停掉它管的东西 | `scripts/gateway.sh stop`（走 `/ops/stop`，再停控制台与服务站） |
| 控制台已挂 / 宿主进程残留 | 按当前项目绝对路径精确向服务进程发送 `SIGTERM`（见下方命令，避免误杀其他检出或 `stratumctl`） |
| 容器形态的节点 | `scripts/cluster.sh down`（或 `--topology two-tier down`） |

控制台离线时停止本仓库宿主进程（假设以绝对路径启动，且 `$PWD` 不含正则元字符）：

```bash
pkill -TERM -f "^$PWD/run/bin/(stratum|stratum-router|stratum-gateway|vecstore_server|mock-embed)( |$)"
```

### 运行时操作（`stratumctl`）

| 命令 | 作用 | 典型用法 |
|---|---|---|
| `admin health` | 健康检查（三态） | `stratumctl admin health`（`HEALTHY` 退出码 0，非健康非 0） |
| `admin status` | 系统状态：删除失败 KB / 永久失败 / 数据缺失 / 删除中 / WAL / 资源 | `stratumctl admin status`、`stratumctl -o json admin status` |
| `admin cluster` | 集群 Raft leader 与成员概况 | `stratumctl admin cluster` |
| `admin failed` / `abandon` | 查看或强制放弃 `DATA_FAILED_PERMANENT` 版本 | `stratumctl admin failed [kb]`、`stratumctl admin abandon <KB-ID> <版本>` |
| `kb list` / `get` | 列出知识库或查看配置与激活版本 | `stratumctl kb list`、`stratumctl kb get <KB-ID>` |
| `kb create` / `delete` | 创建或异步删除知识库 | `stratumctl kb create --name 手册 --index-type IVF --similarity EUCLIDEAN --quantizer SQ8` |
| `kb set-max-versions` | 动态调整最大保留版本数 | `stratumctl kb set-max-versions <KB-ID> 10` |
| `version list` | 版本链（数据状态 + 是否删除中） | `stratumctl version list <KB-ID>` |
| `version create` | **改内容**：新增/更新/删除文档，生成新版本（默认以链尾为父版本） | 见下 |
| `version await` | 等待版本落盘（`DATA_DURABLE`） | `stratumctl version await <KB-ID> <版本> --timeout 5m` |
| `version rollback` | 切换激活版本（发布/回滚，无停机） | `stratumctl version rollback <KB-ID> <版本>` |
| `version delete` | 删除版本（`subtree` / `single` / `ancestors`） | `stratumctl version delete <KB-ID> <版本> --mode single` |
| `version discard` | 放弃未落盘的 `PENDING` 版本 | `stratumctl version discard <KB-ID> <版本>` |
| `version rebuild` / `warmup` | 重建索引或预热版本索引到内存 | `stratumctl version rebuild <KB-ID> <版本>`、`stratumctl version warmup <KB-ID> <版本>` |
| `pending list` / `status` / `resend` / `discard` | 管理本机幂等写入记录（`~/.stratum/pending.json`） | `stratumctl pending list`、`stratumctl pending resend <REQ-ID>` |
| `query` | 检索：`--text` 调 embed 服务，`--vector` / `--vector-file` 直接传向量 | `stratumctl query <KB-ID> --text "…" --top-k 5` |
| `cache stats` / `clear` | 查看或清理本机按服务站隔离的版本查询缓存 | `stratumctl cache stats`、`stratumctl cache clear --kb <KB-ID> --version <版本>` |
| `storage dir` / `register` / `node` / `migrate` / `drain` | 存储目录与副本迁移运维 | `stratumctl storage dir` |

### 改内容的推荐流程

写入是异步的：接口返回只是「版本已分配」。**确认落地**再发布：

```bash
# 1. 改内容（产生新版本；--parent 省略时默认取链尾非删除版本；--wait 等待落盘）
stratumctl version create kb-xxx --add d1 --content "…" --wait
# 如需单独等待已有版本落盘（仅 DONE 返回退出码 0）
stratumctl version await kb-xxx <版本> --timeout 5m
# 2. 发布
stratumctl version rollback kb-xxx <版本>
# 3. 验证（指定 --version 时自动命中本机不可变版本查询缓存）
stratumctl query kb-xxx --text "…" --top-k 5
```

`--file` 同时支持裸数组与 `{"changes": [...]}` 两种格式（`--file -` 从标准输入读取）：

```json
{"changes": [
  {"op": "ADD",    "doc_id": "d1", "content": "新文档"},
  {"op": "UPDATE", "doc_id": "d2", "content": "修改后的全文"},
  {"op": "DELETE", "doc_id": "d3"}
]}
```

**版本链语义**：不写 `--parent` 时，CLI 自动取链尾最新的非删除版本作为父版本（与 Web 控制台一致），确保连续写入保留已有文档基线；如需基于特定版本创建，可显式传 `--parent <版本>`。

### 卡住的版本与索引故障怎么处置

`stratumctl admin status` / `stratumctl version await` 会把**数据侧**需要人工处置的状态报出来并返回非 0 退出码；注意两者**不报告节点本地的索引构建失败**（`admin status` 不聚合各节点本地熔断，`version await` 只等待数据落盘），数据已落盘但索引构建失败时需通过各存储节点 `/metrics` 的 `stratum_index_build_circuit_open` 指标告警：

| 信号 / 来源 | 含义 | 处置 |
|---|---|---|
| `data_missing`（`admin status` / `version await`） | 写入方在数据落盘前退出或推送失败 | `stratumctl pending resend <REQ-ID>` 按同一幂等键与父版本重发，或 `stratumctl pending discard <REQ-ID>` / `stratumctl version discard <KB-ID> <版本>` 放弃 |
| `DATA_FAILED_PERMANENT`（`admin status` / `admin failed`） | 控制层耗尽重试预算，不再自动重试 | `stratumctl admin failed` 查看原因，确认后 `stratumctl admin abandon <KB-ID> <版本>` 放弃 |
| `stratum_index_build_circuit_open > 0`（存储节点 `/metrics`） | 节点本地索引构建熔断（不影响已落盘数据） | 排查 embed/vecstore 后，将告警存储节点 ID 传给 `--target-node-id` 执行 `stratumctl version rebuild <KB-ID> <版本> --target-node-id <告警节点ID>` |

### 生成/调整节点配置：`gen-config.py`

```bash
# 单节点
scripts/ops/gen-config.py --node-id 1 --peers "1=localhost:8000=localhost:7000" \
  --out run/configs/node1.yaml

# 两层拓扑：控制节点（跑 Raft，零数据层）与存储节点（从控制组读元数据）
scripts/ops/gen-config.py --role control --node-id 1 \
  --peers "1=c1:8000=c1:7000,2=c2:8000=c2:7000,3=c3:8000=c3:7000" \
  --storage-nodes "11=s1:7000,12=s2:7000,13=s3:7000" --require-auth true \
  --out run/configs/control1.yaml
scripts/ops/gen-config.py --role storage --node-id 11 \
  --peers "1=c1:8000=c1:7000,2=c2:8000=c2:7000,3=c3:8000=c3:7000" \
  --storage-nodes "11=s1:7000,12=s2:7000,13=s3:7000" --require-auth true \
  --out run/configs/storage1.yaml

# 在现有配置上调：--set 任意层级（值自动识别数字/布尔/字符串）
scripts/ops/gen-config.py --base configs/config1.yaml \
  --set index_manager.gc_enabled=true --set gc.version_retention_count=10 \
  --out configs/my-node1.yaml
```

工具只列**真正会被解析的键**（写进来而不被解析的键是静默失效，比不写更糟），并做两条
硬校验：多节点时每个 peer 必须带 service 地址；`role=storage` 时 `node_id` 必须出现在
`--storage-nodes` 里（存储节点从那张表解析自身地址）。`0` / `false` 一律表示「用代码里的
默认值」，默认值与含义见 `configs/config1.yaml` 的注释。

### 给监控用

- `stratumctl admin health`：输出 `HEALTH_STATUS_HEALTHY` / `DEGRADED` / `UNHEALTHY`，仅 `HEALTHY` 时退出码为 0。
- `stratumctl admin status`：存在永久失败版本、数据缺失版本或 `DELETE_FAILED` 知识库时，先输出状态再以非 0 退出码退出（`-o json` 同理）。
- `stratumctl version await` / `version create --wait`：仅在版本落盘（`DONE`）时退出码为 0，超时或失败终态均返回非 0。

## 七、与 Go 侧「运维」页的关系

控制台（`stratum-gateway`）不直接调 docker CLI，而是转调 `scripts/cluster.sh`；页面上的
参数（节点数、端口、网络、镜像、embed）与本文的选项一一对应，`status --json` 的字段也
就是页面渲染用的那份。所以：**命令行怎么操作，页面就怎么操作**，两边不会各自长出一套行为。

它读取的集群级配置在 `run/console.yaml`（首次由 `scripts/gateway.sh` 生成）。旧的
`docker-cluster.sh` / `docker-cluster-both.sh` 脚本已经合并进 `cluster.sh`，老配置里的
脚本名会在加载时就地迁移到 `scripts/cluster.sh`（否则页面按钮会去执行一个已删除的文件）。

## 八、注意

- `run/` 是本地的运行时目录（二进制、日志、控制台配置、数据），不进版本库。
  **彻底清空数据**：停服后删 `run/data/stratum`（Go 侧 Pebble + WAL + Raft）与
  `run/data/vecstore_rocksdb`（C++ RocksDB + Faiss 索引）；容器形态用
  `scripts/cluster.sh --topology two-tier clean`（会删数据卷与网络，不可逆）。
- 两层拓扑下 `POST /api/query-text` 需要控制台能解析**容器名**（`stratum-embed`）：
  宿主进程用 `scripts/gateway.sh --in-docker`，或自己算好向量调 `/api/query`。
- 修改本目录脚本后，控制台正在用的那份不会自动重建：`scripts/gateway.sh build`（或
  `update-all.sh`）。
