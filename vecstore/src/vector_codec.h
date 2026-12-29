#pragma once
#include <string>
#include <vector>
#include "absl/status/statusor.h"

namespace stratum::vecstore {
// SF16 | dimension (LE32) | IEEE binary16 components (LE16) | CRC32C (LE32).
absl::StatusOr<std::string> EncodeVector(const std::vector<float>& vector);
absl::Status ValidateVector(const std::string& value);
// Only for records already checked by ReadEncoded.
std::vector<float> DecodeValidatedVector(const std::string& value);
}  // namespace stratum::vecstore
