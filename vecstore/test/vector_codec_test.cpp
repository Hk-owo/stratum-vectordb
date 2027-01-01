#include "vecstore/src/vector_codec.h"
#include <cmath>
#include <random>
#include "gtest/gtest.h"

namespace stratum::vecstore {
namespace {
TEST(VectorCodec, AllFiniteBinary16PatternsRoundTrip) {
  std::vector<float> values;
  std::string expected;
  for (unsigned bits = 0; bits < 65536; ++bits) {
    int exp = (bits >> 10) & 31;
    if (exp == 31)
      continue;
    int fraction = bits & 1023;
    float x = exp ? std::ldexp(float(1024 + fraction), exp - 25) : std::ldexp(float(fraction), -24);
    values.push_back(bits & 0x8000 ? -x : x);
    expected.push_back(static_cast<char>(bits & 255));
    expected.push_back(static_cast<char>(bits >> 8));
  }
  auto wire = EncodeVector(values);
  ASSERT_TRUE(wire.ok());
  ASSERT_TRUE(ValidateVector(*wire).ok());
  EXPECT_EQ(wire->substr(8, expected.size()), expected);
  auto decoded = DecodeValidatedVector(*wire);
  EXPECT_EQ(decoded, values);
  EXPECT_TRUE(std::signbit(decoded[31744]));
}
TEST(VectorCodec, BoundariesAndRoundToEven) {
  for (float x : {NAN, INFINITY, -INFINITY, 65505.f, -65505.f, 0x1p-25f})
    EXPECT_FALSE(EncodeVector({x}).ok());
  EXPECT_FALSE(EncodeVector({}).ok());
  EXPECT_FALSE(EncodeVector(std::vector<float>(65537)).ok());
  auto wire = EncodeVector({1.f + 0x1p-11f, 1.f + 3 * 0x1p-11f, 65504.f, 0x1p-24f});
  ASSERT_TRUE(wire.ok());
  EXPECT_EQ(DecodeValidatedVector(*wire),
            (std::vector<float>{1.f, 1.f + 0x1p-9f, 65504.f, 0x1p-24f}));
}

// Range and underflow cases inspired by pgvector/test/sql/halfvec.sql.
// Stratum bounds the input before rounding and only rejects total underflow.
TEST(VectorCodec, RangeAndPartialUnderflow) {
  for (float sign : {1.f, -1.f}) {
    for (float x : {65519.f, 65520.f, INFINITY}) {
      EXPECT_FALSE(EncodeVector({1.f, sign * x}).ok());
    }
    EXPECT_FALSE(EncodeVector({1e-8f, -1e-8f}).ok());
    auto wire = EncodeVector({sign * 1e-8f, sign * 65504.f});
    ASSERT_TRUE(wire.ok());
    auto values = DecodeValidatedVector(*wire);
    EXPECT_EQ(values[0], 0.f);
    EXPECT_EQ(std::signbit(values[0]), sign < 0);
    EXPECT_EQ(values[1], sign * 65504.f);
  }
}

// Faiss tests/test_standalone_codec.py::test_SQ3 compares squared
// reconstruction errors. Use a fixed [-1,1] scalar grid as the 8-bit baseline.
TEST(VectorCodec, ReconstructionErrorBelowUniformEightBit) {
  std::mt19937 rng(42);
  std::uniform_real_distribution<float> dist(-1, 1);
  std::vector<float> values(4096);
  for (auto& x : values) x = dist(rng);
  auto wire = EncodeVector(values);
  ASSERT_TRUE(wire.ok());
  auto restored = DecodeValidatedVector(*wire);
  double fp16 = 0, sq8 = 0;
  for (size_t i = 0; i < values.size(); i++) {
    double x = values[i];
    double y = std::round((x + 1) * 127.5) / 127.5 - 1;
    fp16 += (restored[i] - x) * (restored[i] - x);
    sq8 += (y - x) * (y - x);
  }
  EXPECT_LT(fp16, sq8);
}
}  // namespace
}  // namespace stratum::vecstore
