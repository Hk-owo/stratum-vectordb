#!/usr/bin/env bash
# kb-rebuild.sh — 重建指定版本的索引（异步）。
#
# 适用场景：status.sh 显示某版本索引构建失败（本地熔断），修复了原因
# （如 embed 服务恢复、vecstore 恢复）后清除熔断并重新触发构建。
#
# 用法：
#   scripts/ops/kb-rebuild.sh <知识库ID> <版本号> [--target-node-id <节点ID>]
#   scripts/ops/kb-rebuild.sh kb-xxx 3
#   scripts/ops/kb-rebuild.sh kb-xxx 3 --target-node-id 11
#
# 接口异步返回，构建在后台进行；可用 status.sh 观察熔断状态。

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

KB_ID=""
VERSION=""
TARGET_NODE_ID=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --target-node-id) TARGET_NODE_ID="$2"; shift 2 ;;
    -h|--help) echo "用法: $0 <知识库ID> <版本号> [--target-node-id <节点ID>] [--api URL]"; exit 0 ;;
    -a|--api) STRATUM_API="http://${2#http://}"; STRATUM_API="${STRATUM_API%/}"; shift 2 ;;
    *)
      if [[ -z "$KB_ID" ]]; then KB_ID="$1"; else VERSION="$1"; fi
      shift ;;
  esac
done

if [[ -z "$KB_ID" || -z "$VERSION" ]]; then
  echo "错误：用法 $0 <知识库ID> <版本号> [--target-node-id <节点ID>]" >&2
  exit 1
fi

if [[ -n "$TARGET_NODE_ID" ]]; then
  body=$(jq -n --argjson v "$VERSION" --argjson n "$TARGET_NODE_ID" '{version_id: $v, target_node_id: $n}')
else
  body=$(jq -n --argjson v "$VERSION" '{version_id: $v}')
fi
resp=$(curl -sS -w $'\n%{http_code}' -X POST \
  "$STRATUM_API/api/knowledge-bases/$(jq -rn --arg v "$KB_ID" '$v|@uri')/rebuild" \
  -H 'Content-Type: application/json' --data "$body") || {
  echo "错误：无法连接 $STRATUM_API" >&2
  exit 1
}
code="${resp##*$'\n'}"
resp="${resp%$'\n'*}"
if [[ ! "$code" =~ ^2[0-9][0-9]$ ]]; then
  echo "$resp" | jq . >&2
  echo "错误：HTTP $code" >&2
  exit 1
fi

# success=false 表示服务端没有接受这次重建（例如版本不存在或状态不允许）。
if [[ "$(echo "$resp" | jq -r '.success // false')" != "true" ]]; then
  echo "$resp" | jq . >&2
  echo "错误：重建未被接受（服务端 success=false）" >&2
  exit 1
fi
echo "已触发重建：知识库 $KB_ID 版本 $VERSION（后台异步，可用 kb-versions.sh 观察状态）"
