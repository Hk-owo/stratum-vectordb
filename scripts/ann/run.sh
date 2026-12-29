#!/usr/bin/env bash
# Run from the repository root. Each invocation owns one disposable cluster.
set -euo pipefail
image=${1:?storage image}
dataset=$(realpath "${2:?dataset directory}")
[[ -s $dataset/queries.json && -s $dataset/vectors.f32 ]]
mkdir -p build/ann
work=$(mktemp -d "$PWD/build/ann/cluster.XXXXXXXX")
network="stratum-ann-${work##*.}"
subnet="10.213.$((RANDOM % 256))"
docker network create --subnet "$subnet.0/24" "$network" >/dev/null
containers=()
cleanup() {
  if ((${#containers[@]})); then docker rm -f "${containers[@]}" >/dev/null || true; fi
  docker network rm "$network" >/dev/null || true
  rm -f "$work"/*.yaml "$work/embed"
  rmdir "$work"
}
trap cleanup EXIT
# Always run the station inside this network, even in an existing T4 shell.
unset STRATUM_T4_STATION_ADDR
export STRATUM_STATION_SECRET
STRATUM_STATION_SECRET=$(openssl rand -hex 32)
export STRATUM_T4_STATION_NETWORK=$network STRATUM_ANN_QUERIES="$dataset/queries.json" STRATUM_VOLUME_BATCH=10000
export STRATUM_T4_NODE_SERVICES="$subnet.11,$subnet.12,$subnet.13"
export STRATUM_T4_STORAGE_SERVICES="$subnet.21,$subnet.22,$subnet.23"
CGO_ENABLED=0 go build -o "$work/embed" scripts/ann/embed.go
containers+=("$(docker run -d --network "$network" --ip "$subnet.5" -v "$work/embed:/embed:ro" -v "$dataset/vectors.f32:/vectors:ro" alpine:latest /embed /vectors)")
for role in control storage; do
  for i in 1 2 3; do
    id=$i
    if [[ $role == storage ]]; then id=$((10+i)); fi
    cfg="$work/$id.yaml"
    cat > "$cfg" <<YAML
node:
  node_id: $id
  role: $role
  require_authenticated: true
  station_secret: "$STRATUM_STATION_SECRET"
  grpc_addr: "0.0.0.0:7000"
  raft_addr: "0.0.0.0:8000"
  metrics_addr: "0.0.0.0:9000"
raft:
  heartbeat_interval_ms: 200
  election_timeout_min_ms: 2000
  election_timeout_max_ms: 4000
  peers:
$(for j in 1 2 3; do printf '    - id: %d\n      addr: "%s.1%d:8000"\n      service_addr: "%s.1%d:7000"\n' "$j" "$subnet" "$j" "$subnet" "$j"; done)
storage:
  data_dir: "/var/lib/stratum/node$id"
  nodes:
$(for j in 1 2 3; do printf '    - id: %d\n      addr: "%s.2%d:7000"\n' "$((j+10))" "$subnet" "$j"; done)
vecstore:
  grpc_addr: "127.0.0.1:7100"
embed:
  service_addr: "http://$subnet.5:8080"
write_coordinator:
  max_retries: 5
  retry_base_interval_ms: 100
  max_concurrent_document_writes: 12
index_manager:
  default_quantizer: "OFF"
  flat_threshold_chunks: 1024
  ivf_threshold_chunks: 200000
logging:
  level: warn
YAML
    containers+=("$(docker run -d --network "$network" --ip "$subnet.$((id+10))" --name "$network-${role:0:1}$i" -e OMP_NUM_THREADS=2 -e OPENBLAS_NUM_THREADS=1 -v "$cfg:/etc/stratum/config.yaml:ro" "$image")")
  done
done
sleep 10
go test -tags=docker ./integration/docker -run '^TestANN$' -count=1 -v -timeout 35m
