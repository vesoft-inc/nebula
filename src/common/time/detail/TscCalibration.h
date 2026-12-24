/* Copyright (c) 2026 vesoft inc. All rights reserved.
 *
 * This source code is licensed under Apache 2.0 License.
 */

#ifndef COMMON_TIME_DETAIL_TSCCALIBRATION_H_
#define COMMON_TIME_DETAIL_TSCCALIBRATION_H_

#include <cstdint>
#include <optional>

namespace nebula {
namespace time {

struct TscCalibration {
  double secondsPerTick;
  double millisecondsPerTick;
  double microsecondsPerTick;

  static std::optional<TscCalibration> measure(uint64_t firstTick,
                                               uint64_t tick,
                                               int64_t elapsedUs) {
    if (elapsedUs <= 0 || tick <= firstTick) {
      return std::nullopt;
    }
    // Truncating the rate at an integer boundary rescales every tick since startup.
    const double ticksPerUs =
        static_cast<double>(tick - firstTick) / static_cast<double>(elapsedUs);
    return TscCalibration{
        1.0 / ticksPerUs / 1000000.0, 1.0 / ticksPerUs / 1000.0, 1.0 / ticksPerUs};
  }
};

}  // namespace time
}  // namespace nebula
#endif  // COMMON_TIME_DETAIL_TSCCALIBRATION_H_
