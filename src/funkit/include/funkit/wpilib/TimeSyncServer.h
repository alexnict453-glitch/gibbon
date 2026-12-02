#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "pdcsu_units.h"

namespace funkit::wpilib {

struct UdpVisionFrame {
  pdcsu::units::second_t arrival{0};
  uint32_t seq = 0;
  double sync_rtt_ms = -1.0;
  std::vector<double> result;
};

class TimeSyncServer {
public:
  static void Start(int port);
  static void DrainVisionFrames(
      size_t camera_id, std::vector<UdpVisionFrame>& out);
};

}  // namespace funkit::wpilib
