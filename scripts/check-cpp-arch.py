#!/usr/bin/env python3
"""C++ vecstore 架构边界检查脚本。

通过静态扫描 vecstore/{include,src,cmd,test} 中的 #include 依赖，
强制执行分层隔离与无环约束，无需编译 Faiss/RocksDB 即可在秒级完成检查。
"""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
VECSTORE_DIR = ROOT / "vecstore"
SCAN_DIRS = ("include", "src", "cmd", "test")
INCLUDE_RE = re.compile(r'^\s*#\s*include\s*"([^"]+)"')


def iter_cpp_files() -> list[pathlib.Path]:
    files: list[pathlib.Path] = []
    for sub in SCAN_DIRS:
        d = VECSTORE_DIR / sub
        if not d.is_dir():
            continue
        for p in sorted(d.rglob("*")):
            if p.is_file() and p.suffix in {".h", ".hpp", ".cpp", ".cc"}:
                files.append(p)
    return files


def extract_includes(path: pathlib.Path) -> list[tuple[int, str]]:
    includes: list[tuple[int, str]] = []
    for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        m = INCLUDE_RE.match(line)
        if m:
            includes.append((lineno, m.group(1)))
    return includes


def check_rules(rel_path: str, lineno: int, inc: str) -> str | None:
    # 1. 禁止任何模块反向依赖 cmd 入口层或 test 测试层
    if inc.startswith("vecstore/cmd/"):
        return "禁止依赖 vecstore/cmd/ 入口层"
    if inc.startswith("vecstore/test/"):
        return "禁止依赖 vecstore/test/ 测试文件"

    # 2. include/ 公共接口层隔离：禁止依赖 src/ 与重型实现库
    if rel_path.startswith("vecstore/include/"):
        if inc.startswith("vecstore/src/"):
            return "vecstore/include/ 接口层禁止反向依赖 vecstore/src/ 实现层"
        for heavy in ("faiss/", "rocksdb/", "grpcpp/", "grpc/", "vecstore.grpc.pb.h", "vecstore.pb.h"):
            if inc.startswith(heavy) or inc == heavy:
                return f"vecstore/include/ 接口层禁止泄漏具体实现依赖 ({inc})"

    # 3. src/ 模块间解耦：rocksdb_storage、hnsw_index、grpc_service 之间通过 include/ 接口解耦
    name = pathlib.Path(rel_path).name
    if name.startswith("rocksdb_storage."):
        if inc.startswith(("vecstore/src/hnsw_index", "vecstore/src/grpc_service", "faiss/", "grpcpp/", "grpc/")):
            return f"rocksdb_storage 存储层禁止依赖索引或 gRPC 服务层 ({inc})"
    elif name.startswith("hnsw_index."):
        if inc.startswith(("vecstore/src/rocksdb_storage", "vecstore/src/grpc_service", "rocksdb/", "grpcpp/", "grpc/")):
            return f"hnsw_index 索引层禁止依赖 RocksDB 实现或 gRPC 服务层 ({inc})"
    elif name.startswith("grpc_service."):
        if inc.startswith(("vecstore/src/rocksdb_storage", "rocksdb/")):
            return f"grpc_service 服务层应通过 ChunkStorage 接口解耦，禁止直接依赖 RocksDB ({inc})"
    elif name.startswith("key_codec."):
        if inc.startswith(("vecstore/src/", "faiss/", "rocksdb/", "grpcpp/", "grpc/")):
            return f"key_codec 基础编解码模块禁止依赖其他实现或重型三方库 ({inc})"

    return None


def find_include_cycles(graph: dict[str, list[str]]) -> list[list[str]]:
    visited: dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=done
    stack: list[str] = []
    cycles: list[list[str]] = []

    def dfs(node: str) -> None:
        visited[node] = 1
        stack.append(node)
        for nxt in graph.get(node, []):
            state = visited.get(nxt, 0)
            if state == 1:
                idx = stack.index(nxt)
                cycles.append(stack[idx:] + [nxt])
            elif state == 0:
                dfs(nxt)
        stack.pop()
        visited[node] = 2

    for n in sorted(graph):
        if visited.get(n, 0) == 0:
            dfs(n)
    return cycles


def main() -> int:
    violations: list[str] = []
    header_graph: dict[str, list[str]] = {}

    for path in iter_cpp_files():
        rel = path.relative_to(ROOT).as_posix()
        is_header = path.suffix in {".h", ".hpp"}
        if is_header:
            header_graph.setdefault(rel, [])

        for lineno, inc in extract_includes(path):
            if err := check_rules(rel, lineno, inc):
                violations.append(f"{rel}:{lineno}: {err} (#include \"{inc}\")")
            if is_header and inc.startswith("vecstore/"):
                header_graph[rel].append(inc)

    for cycle in find_include_cycles(header_graph):
        violations.append("检测到头文件循环依赖: " + " -> ".join(cycle))

    if violations:
        print("C++ 架构边界检查失败：", file=sys.stderr)
        for v in violations:
            print(f"  - {v}", file=sys.stderr)
        return 1

    print("C++ 架构边界检查通过 (0 issues).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
