#include "vecstore/src/vector_codec.h"
#include <cmath>
#include <cstdint>
#include <cstring>
#include "absl/crc/crc32c.h"

namespace stratum::vecstore {
namespace {
constexpr size_t kMaxDim = 65536;
static_assert(sizeof(_Float16) == 2 && __FLT16_MANT_DIG__ == 11);
void Append(std::string& s, uint32_t n, int bytes) {
  for (int i = 0; i < bytes; i++) {
    s.push_back(static_cast<char>(n & 255));
    n >>= 8;
  }
}
uint32_t Load(const char* p, int bytes) {
  uint32_t n = 0;
  for (int i = bytes - 1; i >= 0; --i) n = (n << 8) | static_cast<unsigned char>(p[i]);
  return n;
}
uint32_t Checksum(absl::string_view s) {
  return static_cast<uint32_t>(absl::ComputeCrc32c(s));
}
}  // namespace
absl::StatusOr<std::string> EncodeVector(const std::vector<float>& vector) {
  if (vector.empty() || vector.size() > kMaxDim)
    return absl::InvalidArgumentError("invalid SF16 dimension");
  std::string out = "SF16";
  out.reserve(12 + 2 * vector.size());
  Append(out, static_cast<uint32_t>(vector.size()), 4);
  bool nonzero = false, retained = false;
  for (float x : vector) {
    if (!std::isfinite(x) || std::abs(x) > 65504)
      return absl::InvalidArgumentError("component outside finite FP16 range");
    const auto half = static_cast<_Float16>(x);
    uint16_t bits;
    std::memcpy(&bits, &half, sizeof(bits));
    nonzero |= x != 0;
    retained |= (bits & 0x7fff) != 0;
    Append(out, bits, 2);
  }
  if (nonzero && !retained)
    return absl::InvalidArgumentError("vector underflows to zero in FP16");
  Append(out, Checksum(out), 4);
  return out;
}
absl::Status ValidateVector(const std::string& value) {
  if (value.size() < 14 || value.compare(0, 4, "SF16") != 0)
    return absl::InvalidArgumentError("invalid SF16 header");
  const auto dim = Load(value.data() + 4, 4);
  if (dim > kMaxDim || value.size() != 12 + 2 * dim)
    return absl::InvalidArgumentError("invalid SF16 length");
  const auto end = value.size() - 4;
  if (Checksum(absl::string_view(value.data(), end)) != Load(value.data() + end, 4))
    return absl::InvalidArgumentError("SF16 checksum mismatch");
  for (size_t i = 9; i < end; i += 2)
    if ((value[i] & 0x7c) == 0x7c)
      return absl::InvalidArgumentError("nonfinite SF16 component");
  return absl::OkStatus();
}
std::vector<float> DecodeValidatedVector(const std::string& value) {
  std::vector<float> out((value.size() - 12) / 2);
  for (size_t i = 0; i < out.size(); ++i) {
    uint16_t bits = static_cast<uint16_t>(Load(value.data() + 8 + 2 * i, 2));
    _Float16 half;
    std::memcpy(&half, &bits, sizeof(bits));
    out[i] = static_cast<float>(half);
  }
  return out;
}
}  // namespace stratum::vecstore
