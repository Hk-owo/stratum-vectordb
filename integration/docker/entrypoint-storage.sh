#!/bin/sh
# entrypoint-storage.sh — a storage node's container: the vecstore first, then
# the storage layer itself.
#
# Both run in one container because they share a filesystem. The storage layer
# writes an index's files (.index, .ids) into the node's data directory and the
# vecstore loads them from those same paths, so putting them in one container is
# what lets the vecstore be a plain local process again instead of something the
# host has to reach into the node's data directory to serve.
#
# The vecstore listens on the container's loopback only: it is the storage
# layer's private engine, not an endpoint peers or clients talk to. Peer traffic
# is DataSyncService, which the storage layer serves.
set -e

VECSTORE_DATA="${STRATUM_VECSTORE_DATA:-/var/lib/stratum/vecstore}"
VECSTORE_ADDR="${STRATUM_VECSTORE_ADDR:-127.0.0.1:7100}"
# The root the vecstore's on-disk index RPCs may touch (M4 of
# docs/参考/code-review-2026-09-24.md). The storage layer writes
# `<data>/index/<kbID>/...`, so the root is `<data>/index` — NOT `<data>`: these
# RPCs write any path they are handed, and `<data>` also holds the RocksDB chunk
# store and the document/metadata stores, which a single Save() can overwrite
# (C3 of docs/参考/code-review-2026-10-18.md).
# Derived from the node's own data_dir (`<data_dir>/index`), so the root matches
# where the indexes actually are and still excludes the chunk store, the document
# store and the metadata stores that live beside them.
NODE_DATA_DIR="$(sed -n 's/^[[:space:]]*data_dir:[[:space:]]*//p' /etc/stratum/config.yaml | head -n1 | tr -d '"')"
VECSTORE_INDEX_DIR="${STRATUM_VECSTORE_INDEX_DIR:-${NODE_DATA_DIR:-/var/lib/stratum}/index}"

mkdir -p /var/log/stratum

# The control role keeps no data storage, so it has no index for a vecstore to
# serve. Starting one — or even creating its data directory — would leave the
# container with storage-shaped leftovers it has no use for, which is exactly
# what this role is meant not to have.
ROLE="$(sed -n 's/^[[:space:]]*role:[[:space:]]*//p' /etc/stratum/config.yaml | head -n1)"
if [ "$ROLE" = "control" ]; then
  echo "role=control: no vecstore to start, no vecstore data dir to create" >&2
  exec /usr/local/bin/stratum -config /etc/stratum/config.yaml
fi

mkdir -p "$VECSTORE_DATA"
STRATUM_VECSTORE_REMOVE_TOKEN="$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')"
export STRATUM_VECSTORE_REMOVE_TOKEN

# The host's loader runs the host-linked binary with the host's libraries
# alongside it — see the note in Dockerfile.storage.
/opt/stratum/lib/ld-linux-x86-64.so.2 --library-path /opt/stratum/lib \
  /opt/stratum/vecstore_server \
  --grpc_addr="$VECSTORE_ADDR" \
  --rocksdb_path="$VECSTORE_DATA" \
  --index_dir="$VECSTORE_INDEX_DIR" \
  >>/var/log/stratum/vecstore.log 2>&1 &

# Let it bind before the storage layer's startup reconcile asks it for indexes.
# A miss here is not fatal (that reconcile degrades to a warning), but starting
# in order keeps the boot log free of an error that is not one.
sleep 2

exec /usr/local/bin/stratum -config /etc/stratum/config.yaml
