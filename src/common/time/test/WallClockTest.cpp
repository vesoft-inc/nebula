/* Copyright (c) 2019 vesoft inc. All rights reserved.
 *
 * This source code is licensed under Apache 2.0 License.
 */

#include <gtest/gtest.h>

#include "common/base/Base.h"
#include "common/time/WallClock.h"
#include "common/time/detail/TscCalibration.h"

using nebula::time::TscCalibration;
using nebula::time::WallClock;

TEST(TscCalibration, PreservesFractionalTicksPerMicrosecond) {
  const auto scale = TscCalibration::measure(100, 4901, 2);
  ASSERT_TRUE(scale.has_value());
  EXPECT_DOUBLE_EQ(1.0 / 2400.5, scale->microsecondsPerTick);
  EXPECT_DOUBLE_EQ(1.0 / 2400.5 / 1000.0, scale->millisecondsPerTick);
  EXPECT_DOUBLE_EQ(1.0 / 2400.5 / 1000000.0, scale->secondsPerTick);
}

TEST(TscCalibration, CrossesIntegerBoundaryAfterOneDay) {
  constexpr int64_t elapsedUs = 86400LL * 1000000;
  constexpr int64_t previousUs = elapsedUs - 2000000;
  constexpr uint64_t previousTicks = previousUs * 2400ULL - 1;
  constexpr uint64_t ticks = elapsedUs * 2400ULL + 1;

  // Two samples straddle 2400 ticks/us. Integer division would change the
  // converted time by 36,015 ms for the same tick count.
  const auto before = TscCalibration::measure(0, previousTicks, previousUs);
  const auto after = TscCalibration::measure(0, ticks, elapsedUs);
  ASSERT_TRUE(before.has_value());
  ASSERT_TRUE(after.has_value());
  EXPECT_EQ(86400000, static_cast<int64_t>(ticks * before->millisecondsPerTick + 0.5));
  EXPECT_EQ(86400000, static_cast<int64_t>(ticks * after->millisecondsPerTick + 0.5));
}

TEST(TscCalibration, RejectsInvalidSamples) {
  EXPECT_FALSE(TscCalibration::measure(100, 200, 0));
  EXPECT_FALSE(TscCalibration::measure(100, 200, -1));
  EXPECT_FALSE(TscCalibration::measure(100, 100, 10));
  EXPECT_FALSE(TscCalibration::measure(100, 99, 10));
}

TEST(WallClock, TimePointInSeconds) {
  for (int i = 0; i < 100; i++) {
    auto tp1 = WallClock::slowNowInSec();
    auto tp2 = WallClock::fastNowInSec();
    auto tp3 = WallClock::slowNowInSec();

    // Allow one second off
    ASSERT_LE(tp1 - 1, tp2);
    ASSERT_LE(tp2, tp3 + 1);
  }
}

TEST(WallClock, TimePointInMilliSeconds) {
  for (int i = 0; i < 100; i++) {
    auto tp1 = WallClock::slowNowInMilliSec();
    auto tp2 = WallClock::fastNowInMilliSec();
    auto tp3 = WallClock::slowNowInMilliSec();

    // Allow 500 ms off
    ASSERT_LE(tp1 - 500, tp2);
    ASSERT_LE(tp2, tp3 + 500);
  }
}

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::init(&argc, &argv, true);
  google::SetStderrLogging(google::INFO);

  return RUN_ALL_TESTS();
}
