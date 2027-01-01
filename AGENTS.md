# Stratum — AGENTS.md

Stratum 是面向 RAG 的分布式、版本化（MVCC）向量知识库：Go 负责元数据 Raft 共识、集群协调、路由与网关，C++ `vecstore` 负责 Faiss HNSW 检索与 RocksDB FP16 向量存储。

> 本文件只记录**结构地图、架构红线、核心不变量与验证命令**。项目展示见 `README.md`，现行架构总览见 `docs/architecture.md`，决策与演进索引见 `docs/README.md`。

---

## 1. 目录地图

- `cmd/stratum`：核心节点（`role=all|control|storage`）
- `cmd/stratum-router`：无状态服务站（路由、选副本、熔断、鉴权、写入门控）
- `cmd/stratum-gateway`：控制台 HTTP 网关（只连服务站，不直连拓扑）
- `service/`：服务端编排层；`internal/`：核心实现；`client/`：Go SDK；`examples/`：示例
- `api/proto/`：Protobuf 契约与生成代码（Go 输出至 `api/proto/{stratum,kvraft,vecstore}/`，**禁止手改生成文件**）
- `vecstore/`：C++17 向量引擎（依赖根目录 `faiss` 软链 + RocksDB + gRPC），由根目录 `CMakeLists.txt` 驱动
- `web/`：React 19 + Vite 控制台（`oxlint` + `vitest`）；`web/src-tauri/`：Tauri Rust 桌面端
- `scripts/`：集群编排（`cluster.sh`）、本地启停（`gateway.sh`）、架构检查（`check-cpp-arch.py`）、运维 CLI（`ops/*.sh`）
- `integration/`：真实栈与 Docker（T4）集成测试
- `docs/`：本地维护的技术设计文档与 ADR（不入 Git）；`docs.bak-20261214/` 为历史备份，**勿作为现行规范引用**

---

## 2. 架构分层与依赖红线

以下边界由 `.golangci.yml`（`depguard`）、`archtest/arch_test.go`（Go AST 架构测试）和 `scripts/check-cpp-arch.py` 强制校验，编码时直接遵守：

### Go 分层
1. **入口与协议隔离**：任何包禁止反向依赖 `cmd/`；`api/` 禁止依赖 `internal/`、`service/`、`client/`。
2. **SDK 与示例隔离**：`client/` 除 `internal/rpcpool` 外禁止依赖 `internal/` 或 `service/`；`examples/` 只能通过 `client/` 调用。
3. **`internal/` 隔离**：
   - `internal/` 禁止反向依赖 `service/`、`client/`、`examples/`；除 `coordinator` 自身外，其他 `internal/` 包禁止反向依赖 `internal/coordinator`。
   - **基础底层包**（`types`、`errors`、`fsutil`、`pebbleutil`、`bloom`、`authmeta`、`nodestate`、`owner`）禁止依赖其他 `internal/` 包。
   - **底层存储/数据组件**（`storage`、`wal`、`kvstorage`、`chunkdoc`、`docstore`、`tombstone`、`versiondoc`、`versionview`、`rpcpool`、`chunkstore`、`embed`、`splitter`、`wire`、`index`）禁止依赖 `raft`、`kvraft`、`plane`、`router`、`sync`。
4. **控制面/数据面契约**：`internal/plane`（`ControlPlane` / `DataPlane`）只传逻辑对象，禁止泄漏副本数、本地文件路径或节点身份；控制面（`role=control`）不写本地数据。

### C++ `vecstore/` 分层
1. 禁止任何模块依赖 `vecstore/cmd/` 或 `vecstore/test/`，禁止头文件循环依赖。
2. `vecstore/include/` 公共接口层禁止反向依赖 `vecstore/src/`，禁止泄漏 `faiss/`、`rocksdb/`、`grpcpp/`、`grpc/` 或 pb 头文件。
3. `rocksdb_storage`、`hnsw_index`、`grpc_service` 之间只通过 `vecstore/include/` 接口解耦；`key_codec` 禁止引入其他实现或重型三方库。

---

## 3. 核心系统不变量（Linter 查不出来，严禁破坏）

修改核心路径前，务必确认不违背以下约束：

- **MVCC 版本链严格线性**：禁止分叉；建库采用惰性根，空 changes 在根部必须拒绝；切块策略（默认 CDC，见 ADR-0010）按 KB 创建后不可变，确保同库跨版本 ChunkID 一致。
- **数据侧与索引侧状态解耦**：只有**数据侧终态**才能触发物理回收（ADR-0016），索引构建失败绝不能删除数据；父版本未 durable 时返回的 `parent_not_durable` 是正常可重试窗口，不计入失败预算。
- **durable 宣布权归 quorum**：追赶节点补齐数据后不能单方宣布 durable，必须经 quorum 检查确认（ADR-0018）。
- **Raft 与持久化顺序**：
  - **严禁在 Raft apply 路径发起 RPC**（ADR-0011）。
  - WAL 记录帧与 vecstore 索引旁车统一使用 CRC-32C（Castagnoli）校验（ADR-0019）。
  - 写/删路径必须在写 WAL 提交记录前先 flush vecstore；WAL 中间损坏必须拒绝启动而非跳过（ADR-0014）。
- **禁止回退已废弃设计**：
  - 不恢复心跳上行游标/holders 上报，坚持确定性分片 + peer 探测（ADR-0017 替代 ADR-0009）。
  - 不恢复元数据墓碑，删除判定只问当前状态并默认开启删除对账（ADR-0013 替代 ADR-0012）。
- **结构化错误跨进程保真**：节点间与服务站转发必须通过稳定的 wire name / gRPC `ErrorInfo` 传递错误身份，确保跨进程后 `errors.Is` 依然成立（ADR-0023）。
- **存储退化与新鲜度语义**：低于 quorum 时写拒绝、读照常（响应带 `storage_degraded`）；判不出时放行，避免 leader 换届误熔断；读请求带最低版本与 `placement_epoch`，游标不足必须显式拒绝而非返回过时数据。
- **两层拓扑硬约定**：控制节点 ID 为 `1..N`，存储节点 ID 为 `11..1M`（与 `scripts/cluster.sh` 及网关 `/ops/docker/*` 绑定，不可重叠）；默认启用服务站 HMAC 签名鉴权，改动鉴权逻辑需同步检查服务站与节点两端。

---

## 4. 构建、Lint 与测试命令

改动代码后，按影响范围运行对应校验（完整目标见 `Makefile`）：

```bash
# 格式化（注意：golangci-lint run 不查格式，CI 强制校验 gofmt -l .）
make fmt

# 按语言做静态检查（或直接 make lint）
make lint-go      # gofmt + go vet -tags=docker + golangci-lint (含 depguard)
make lint-cpp     # scripts/check-cpp-arch.py + clang-format + clang-tidy
make lint-web     # cd web && npm run lint (oxlint --deny-warnings)
make lint-rust    # cargo fmt --check + cargo clippy -D warnings
make lint-sh      # shellcheck

# 架构测试（Go AST 架构不变量 + C++ 头文件边界）
make arch-test

# 日常单测（非 integration 的 Go 单测 + web vitest）
make test

# 改动 raft / kvraft / index 后必跑竞态检测
go test -race ./internal/kvraft/... ./internal/raft/... ./internal/index/... -timeout 300s -count=1

# 真实栈集成测试（耗时 60-120s，单独运行，勿混入 180s 单测超时）
go test ./integration/ -timeout 600s -count=1
```

**C++ `vecstore` 与 Proto：**
- C++ 快速边界校验：`python3 scripts/check-cpp-arch.py`（无需编译）
- C++ 构建与测试：`cmake -S . -B build -DCMAKE_EXPORT_COMPILE_COMMANDS=ON && cmake --build build -j"$(nproc)" && ctest --test-dir build --output-on-failure`
- 修改 `api/proto/*.proto` 后同步前端类型：`cd web && npm run gen:api`（并同步重新生成对应 Go/C++ pb）

---

## 5. 文档查阅与安全边界

- **先看现行架构与演进链**：涉及跨模块或一致性改动时，先读 `docs/architecture.md` 掌握现行全貌，再查 `docs/README.md` 顶部的「ADR 演进 / 替代关系」，避免参考已被替代的旧 ADR（`0005` / `0006` / `0009` / `0012`）或历史阶段设计稿。
- **按需补文档**：仅当改动架构边界、持久化格式、共识/并发语义或引入不可逆权衡时，同步更新 `docs/architecture.md` 并参照 `docs/templates/adr-template.zh.md` 补充 ADR；普通 bugfix 与小功能不强造文档。
- **敏感文件红线**：仓库根目录的 `.github_token` 及 `run/` 下的运行时密钥（`station-secret`、`console-token` 等）**严禁读取、打印、写入日志或提交到 Git**。
