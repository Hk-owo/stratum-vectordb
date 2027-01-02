#include "vecstore/src/rocksdb_storage.h"

#include <memory>
#include <string>
#include <utility>
#include <vector>
#include "vecstore/src/vector_codec.h"

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "rocksdb/cache.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/table.h"
#include "rocksdb/write_batch.h"
#include "vecstore/include/key_codec.h"

namespace stratum {
namespace vecstore {

namespace {

// ToAbslStatus converts a rocksdb::Status into the equivalent
// absl::Status, preserving the NotFound distinction the ChunkStorage
// interface relies on.
absl::Status ToAbslStatus(const rocksdb::Status& s) {
  if (s.ok()) {
    return absl::OkStatus();
  }
  if (s.IsCorruption())
    return absl::DataLossError(s.ToString());
  if (s.IsNotFound()) {
    return absl::NotFoundError(s.ToString());
  }
  return absl::InternalError(s.ToString());
}

// PrefixUpperBound returns the smallest string strictly greater than every
// string with the given prefix, suitable as an exclusive iterator upper
// bound for a prefix scan. Mirrors the same logic as the Go-side
// internal/pebbleutil.PrefixSuccessor, reimplemented here since this is a
// separate C++ codebase with no shared dependency on the Go module.
// Returns an empty optional-equivalent (here: returns false via the bool
// return) if prefix is empty or all 0xFF bytes, meaning "no finite upper
// bound — scan to the end of the keyspace."
bool PrefixUpperBound(const std::string& prefix, std::string* out) {
  std::string succ = prefix;
  for (int i = static_cast<int>(succ.size()) - 1; i >= 0; --i) {
    if (static_cast<unsigned char>(succ[i]) < 0xFF) {
      succ[i] = static_cast<char>(static_cast<unsigned char>(succ[i]) + 1);
      succ.resize(i + 1);
      *out = succ;
      return true;
    }
  }
  return false;
}

}  // namespace

absl::StatusOr<std::unique_ptr<RocksDBChunkStorage>> RocksDBChunkStorage::Open(
    const std::string& path) {
  rocksdb::BlockBasedTableOptions table_opts;
  table_opts.block_cache = rocksdb::NewLRUCache(128ULL << 20);

  rocksdb::Options options;
  options.create_if_missing = true;
  options.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_opts));
  options.write_buffer_size = 32ULL << 20;
  options.max_write_buffer_number = 2;

  rocksdb::DB* raw_db = nullptr;
  rocksdb::Status status = rocksdb::DB::Open(options, path, &raw_db);
  if (!status.ok()) {
    return absl::InternalError("rocksdb_storage: open " + path + ": " + status.ToString());
  }

  // The empty key cannot occur in the length-prefixed KB key space.
  // Initialize it only in an empty database, under RocksDB's exclusive lock.
  std::unique_ptr<rocksdb::DB> db(raw_db);
  std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(rocksdb::ReadOptions()));
  it->SeekToFirst();
  if (!it->status().ok())
    return ToAbslStatus(it->status());
  if (!it->Valid()) {
    rocksdb::WriteOptions write;
    write.sync = true;
    auto put = db->Put(write, "", "SF16-v1");
    if (!put.ok())
      return ToAbslStatus(put);
  } else if (!it->key().empty() || it->value() != "SF16-v1") {
    return absl::FailedPreconditionError(
        "unsupported chunk database format: use a fresh SF16 directory");
  }
  return std::unique_ptr<RocksDBChunkStorage>(new RocksDBChunkStorage(std::move(db)));
}

absl::Status RocksDBChunkStorage::Write(const std::string& key, const std::vector<float>& vector) {
  if (key.empty())
    return absl::InvalidArgumentError("empty chunk key is reserved");
  auto value = EncodeVector(vector);
  if (!value.ok())
    return value.status();
  return ToAbslStatus(db_->Put(rocksdb::WriteOptions(), key, *value));
}

// FlushWAL pushes the WAL out of the OS page cache and waits for the device to
// confirm it. Writes here are sync=false (each chunk Put would otherwise pay its
// own fsync), so this is the point where a version's vectors actually become
// power-loss durable — and the Go side calls it right before the WAL record that
// claims they did (see ChunkStorage::FlushWAL).
//
// NotSupported is a real failure here, not a no-op: it means this RocksDB was
// opened without a WAL, so nothing on this path can make the writes durable, and
// answering OK would let the caller's COMMIT claim durability that does not
// exist. It surfaces as INTERNAL and fails the write — the safe direction (the
// version is retried rather than silently committed).
absl::Status RocksDBChunkStorage::FlushWAL() {
  return ToAbslStatus(db_->FlushWAL(/*sync=*/true));
}

absl::StatusOr<std::vector<float>> RocksDBChunkStorage::Read(const std::string& key) {
  auto raw = ReadEncoded(key);
  if (!raw.ok())
    return raw.status();
  return DecodeValidatedVector(*raw);
}

absl::StatusOr<std::string> RocksDBChunkStorage::ReadEncoded(const std::string& key) {
  if (key.empty())
    return absl::InvalidArgumentError("empty chunk key is reserved");
  std::string value;
  auto status = db_->Get(rocksdb::ReadOptions(), key, &value);
  if (!status.ok())
    return ToAbslStatus(status);
  auto valid = ValidateVector(value);
  if (!valid.ok())
    return absl::DataLossError(valid.message());
  return value;
}

absl::Status RocksDBChunkStorage::WriteEncoded(const std::string& key, const std::string& value) {
  if (key.empty())
    return absl::InvalidArgumentError("empty chunk key is reserved");
  auto valid = ValidateVector(value);
  if (!valid.ok())
    return valid;
  return ToAbslStatus(db_->Put(rocksdb::WriteOptions(), key, value));
}

absl::StatusOr<bool> RocksDBChunkStorage::Exists(const std::string& key) {
  if (key.empty())
    return absl::InvalidArgumentError("empty chunk key is reserved");
  std::string raw;  // RocksDB has no cheap existence-only check
                    // that's simpler than Get for this use case, since
                    // KeyMayExist() can still false-positive and would
                    // need a Get to confirm anyway.
  rocksdb::Status status = db_->Get(rocksdb::ReadOptions(), key, &raw);
  if (status.ok()) {
    auto valid = ValidateVector(raw);
    if (!valid.ok())
      return absl::DataLossError(valid.message());
    return true;
  }
  if (status.IsNotFound()) {
    return false;
  }
  return ToAbslStatus(status);
}

absl::Status RocksDBChunkStorage::Delete(const std::string& key) {
  if (key.empty())
    return absl::InvalidArgumentError("empty chunk key is reserved");
  rocksdb::Status status = db_->Delete(rocksdb::WriteOptions(), key);
  return ToAbslStatus(status);
}

absl::Status RocksDBChunkStorage::DeleteBatch(const std::vector<std::string>& keys) {
  if (keys.empty()) {
    return absl::OkStatus();
  }
  rocksdb::WriteBatch batch;
  for (const auto& key : keys) {
    if (key.empty()) {
      return absl::InvalidArgumentError("empty chunk key is reserved");
    }
    batch.Delete(key);
  }
  rocksdb::Status status = db_->Write(rocksdb::WriteOptions(), &batch);
  return ToAbslStatus(status);
}

absl::Status RocksDBChunkStorage::DeleteByPrefix(const std::string& prefix) {
  // Refuse any prefix that does not name exactly one knowledge base. This is
  // the whole difference between "drop this KB's chunks" and "drop every
  // chunk in the store": PrefixUpperBound has no byte to bump on an empty
  // prefix, so the iterator below would run from Seek("") to the end of the
  // keyspace and batch-delete everything it passes.
  if (!IsKBPrefix(prefix)) {
    return absl::InvalidArgumentError(
        "rocksdb_storage: DeleteByPrefix: prefix must be the length-prefixed "
        "encoding of a non-empty kb_id; got " +
        std::to_string(prefix.size()) + " byte(s)");
  }

  std::string upper_bound;
  bool has_upper_bound = PrefixUpperBound(prefix, &upper_bound);

  rocksdb::ReadOptions read_options;
  rocksdb::Slice upper_bound_slice;
  if (has_upper_bound) {
    upper_bound_slice = rocksdb::Slice(upper_bound);
    read_options.iterate_upper_bound = &upper_bound_slice;
  }

  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(read_options));
  rocksdb::WriteBatch batch;
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    batch.Delete(it->key());
  }
  if (!it->status().ok()) {
    return ToAbslStatus(it->status());
  }

  rocksdb::Status status = db_->Write(rocksdb::WriteOptions(), &batch);
  return ToAbslStatus(status);
}

absl::StatusOr<uint64_t> RocksDBChunkStorage::DiskUsage() {
  uint64_t size = 0;
  if (!db_->GetIntProperty("rocksdb.estimate-live-data-size", &size)) {
    // Property unavailable (e.g. unsupported RocksDB build). Treat as zero
    // rather than failing the resource-usage snapshot.
    return uint64_t{0};
  }
  return size;
}

}  // namespace vecstore
}  // namespace stratum
