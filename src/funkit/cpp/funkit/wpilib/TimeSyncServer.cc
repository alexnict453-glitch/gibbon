#include "funkit/wpilib/TimeSyncServer.h"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <map>
#include <mutex>
#include <thread>
#include <utility>

#include "funkit/wpilib/time.h"

#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace funkit::wpilib {

namespace {

std::mutex vision_mutex;
std::map<size_t, std::vector<UdpVisionFrame>> vision_queues;

#ifndef _WIN32
constexpr uint16_t kTimeSyncIden = 0x8461;
constexpr uint16_t kVisionIden = 0x8462;
constexpr int kPingSize = 10;
constexpr int kPongSize = 18;
constexpr int kVisionHdrSize = 28;
constexpr int kVisionTagSize = 24;
constexpr uint8_t kMaxVisionTags = 48;
constexpr size_t kMaxPendingUdpFrames = 16;

uint32_t ReadU32BE(const uint8_t* d) {
  return (static_cast<uint32_t>(d[0]) << 24) |
         (static_cast<uint32_t>(d[1]) << 16) |
         (static_cast<uint32_t>(d[2]) << 8) | static_cast<uint32_t>(d[3]);
}

uint64_t ReadU64BE(const uint8_t* d) {
  uint64_t v = 0;
  for (int i = 0; i < 8; i++)
    v = (v << 8) | d[i];
  return v;
}

float ReadF32BE(const uint8_t* d) {
  uint32_t bits = ReadU32BE(d);
  float v = 0.0f;
  std::memcpy(&v, &bits, sizeof(v));
  return v;
}

double ReadF64BE(const uint8_t* d) {
  uint64_t bits = ReadU64BE(d);
  double v = 0.0;
  std::memcpy(&v, &bits, sizeof(v));
  return v;
}

void WriteU64BE(uint8_t* d, uint64_t v) {
  for (int i = 7; i >= 0; i--) {
    d[i] = static_cast<uint8_t>(v & 0xFF);
    v >>= 8;
  }
}

std::atomic<bool> started{false};

void HandleVisionPacket(const uint8_t* buf, size_t n) {
  if (n < static_cast<size_t>(kVisionHdrSize)) return;
  const size_t camera_id = static_cast<size_t>(buf[2]);
  const uint8_t tag_count = buf[3];
  if (tag_count > kMaxVisionTags) return;
  const size_t expected = static_cast<size_t>(kVisionHdrSize) +
                          static_cast<size_t>(tag_count) *
                              static_cast<size_t>(kVisionTagSize);
  if (n < expected) return;

  UdpVisionFrame frame;
  frame.arrival = CurrentFPGATime();
  frame.seq = ReadU32BE(buf + 4);
  const double capture_time_s = ReadF64BE(buf + 8);
  const double capture_age_s = ReadF64BE(buf + 16);
  frame.sync_rtt_ms = static_cast<double>(ReadF32BE(buf + 24));
  frame.result.reserve(2 + static_cast<size_t>(tag_count) * 3);
  frame.result.push_back(capture_time_s);
  frame.result.push_back(capture_age_s);
  for (uint8_t i = 0; i < tag_count; ++i) {
    const uint8_t* p = buf + kVisionHdrSize + i * kVisionTagSize;
    frame.result.push_back(ReadF64BE(p));
    frame.result.push_back(ReadF64BE(p + 8));
    frame.result.push_back(ReadF64BE(p + 16));
  }

  std::lock_guard<std::mutex> lock(vision_mutex);
  auto& q = vision_queues[camera_id];
  if (q.size() >= kMaxPendingUdpFrames) {
    q.erase(q.begin());
  }
  q.push_back(std::move(frame));
}
#endif

}  // namespace

void TimeSyncServer::DrainVisionFrames(
    size_t camera_id, std::vector<UdpVisionFrame>& out) {
  out.clear();
  std::lock_guard<std::mutex> lock(vision_mutex);
  auto it = vision_queues.find(camera_id);
  if (it != vision_queues.end() && !it->second.empty()) {
    std::swap(out, it->second);
  }
}

#ifdef _WIN32

void TimeSyncServer::Start(int port) { (void)port; }

#else

void TimeSyncServer::Start(int port) {
  if (started.exchange(true)) return;

  int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
  if (sockfd < 0) {
    std::cerr << "[TimeSyncServer] socket() failed; time sync disabled"
              << std::endl;
    return;
  }
  int reuse = 1;
  setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (bind(sockfd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) <
      0) {
    std::cerr << "[TimeSyncServer] bind to UDP " << port
              << " failed; time sync disabled" << std::endl;
    close(sockfd);
    return;
  }

  std::thread([sockfd] {
    uint8_t buf[1500];
    for (;;) {
      pollfd pfd{sockfd, POLLIN, 0};
      if (poll(&pfd, 1, 1000) <= 0) continue;
      sockaddr_in sender{};
      socklen_t sender_len = sizeof(sender);
      ssize_t n = recvfrom(sockfd, buf, sizeof(buf), 0,
          reinterpret_cast<sockaddr*>(&sender), &sender_len);
      if (n < 2) continue;
      const uint16_t magic = static_cast<uint16_t>((buf[0] << 8) | buf[1]);
      if (magic == kVisionIden) {
        HandleVisionPacket(buf, static_cast<size_t>(n));
        continue;
      }
      if (magic != kTimeSyncIden || n < kPingSize) continue;

      uint64_t fpga_us = static_cast<uint64_t>(CurrentFPGATime().value() * 1e6);
      uint8_t pong[kPongSize];
      pong[0] = kTimeSyncIden >> 8;
      pong[1] = kTimeSyncIden & 0xFF;
      WriteU64BE(pong + 2, fpga_us);
      WriteU64BE(pong + 10, ReadU64BE(buf + 2));
      sendto(sockfd, pong, kPongSize, 0,
          reinterpret_cast<const sockaddr*>(&sender), sender_len);
    }
  }).detach();
}

#endif

}  // namespace funkit::wpilib
