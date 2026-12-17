#pragma once

#include "../core/AudioTypes.h"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstring>
#include <cstdint>
#include <string>
#include <vector>

namespace twilight::audio::ffmpeg {

// Platform CDNs reject bare clients: they expect the site Referer that normally serves the
// media. Keep this host table in sync with origin_hint() in crates/twilight-plugins/src/mv_media.rs
// (official media grants, covers, MV) and the third-party direct-download client in proxy.rs.
inline std::string httpRefererForUrl(const std::string& source) {
  const size_t schemeEnd = source.find("://");
  if (schemeEnd == std::string::npos) return {};
  std::string scheme = source.substr(0, schemeEnd);
  std::transform(scheme.begin(), scheme.end(), scheme.begin(),
                 [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
  if (scheme != "http" && scheme != "https") return {};

  const size_t authorityBegin = schemeEnd + 3;
  size_t authorityEnd = source.find_first_of("/?#", authorityBegin);
  if (authorityEnd == std::string::npos) authorityEnd = source.size();
  size_t hostBegin = authorityBegin;
  const size_t at = source.find('@', authorityBegin);
  if (at != std::string::npos && at < authorityEnd) hostBegin = at + 1;
  size_t hostEnd = authorityEnd;
  if (hostBegin < hostEnd && source[hostBegin] == '[') {
    const size_t close = source.find(']', hostBegin);
    if (close == std::string::npos || close >= hostEnd) return {};
    hostEnd = close + 1;
  } else {
    const size_t colon = source.find(':', hostBegin);
    if (colon != std::string::npos && colon < hostEnd) hostEnd = colon;
  }
  if (hostBegin >= hostEnd) return {};
  std::string host = source.substr(hostBegin, hostEnd - hostBegin);
  std::transform(host.begin(), host.end(), host.begin(),
                 [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
  while (!host.empty() && host.back() == '.') host.pop_back();
  if (host.empty()) return {};

  const auto belongs = [&](const char* domain) {
    const std::string suffix(domain);
    return host == suffix ||
           (host.size() > suffix.size() &&
            host.compare(host.size() - suffix.size(), suffix.size(), suffix) == 0 &&
            host[host.size() - suffix.size() - 1] == '.');
  };
  if (belongs("bilibili.com") || belongs("bilivideo.com") || belongs("bilivideo.cn") ||
      belongs("hdslb.com")) {
    return "https://www.bilibili.com/";
  }
  if (belongs("163.com") || belongs("126.net")) return "https://music.163.com/";
  if (belongs("qq.com") || belongs("gtimg.cn")) return "https://y.qq.com/";
  if (belongs("kugou.com")) return "https://www.kugou.com/";
  return {};
}

// FFmpeg expects CRLF-terminated header lines in the "headers" option. The browser-like
// User-Agent is passed separately through the "user_agent" open option.
inline std::string buildHttpOpenHeaders(const std::string& source) {
  std::string headers = "Accept: */*\r\nAccept-Language: zh-CN,zh;q=0.9,en;q=0.8\r\n";
  const std::string referer = httpRefererForUrl(source);
  if (!referer.empty()) headers += "Referer: " + referer + "\r\n";
  return headers;
}

// The WavPack block flag distinguishes DSD from both integer and floating PCM.
// FFmpeg decodes WavPack DSD to PCM but keeps AV_CODEC_ID_WAVPACK for the source.
inline bool wavPackHeaderIsDsd(const uint8_t* header, size_t size) {
  return header && size >= 32 && std::memcmp(header, "wvpk", 4) == 0 &&
         (header[27] & 0x80) != 0;
}

inline void zeroPcmBlock(PcmBlock& block) {
  if (!block.data || block.byteSize == 0) return;
  std::memset(block.data, 0, block.byteSize);
}

inline void zeroPcmBlockTail(PcmBlock& block, size_t copiedFrames) {
  if (!block.data || block.byteSize == 0 || block.frames == 0) return;
  const size_t bytesPerFrame = audioFormatBytesPerFrame(block.format);
  if (bytesPerFrame == 0) {
    zeroPcmBlock(block);
    return;
  }

  const size_t preservedFrames = std::min(copiedFrames, block.frames);
  const size_t offset = preservedFrames * bytesPerFrame;
  if (offset >= block.byteSize) return;

  const size_t requestedTailBytes = (block.frames - preservedFrames) * bytesPerFrame;
  const size_t byteCount = std::min(requestedTailBytes, block.byteSize - offset);
  std::memset(block.data + offset, 0, byteCount);
}

inline bool canDirectWriteConvertedSamples(AudioSampleFormat format) {
  return format != AudioSampleFormat::Int24Interleaved && audioSampleFormatBytes(format) > 0;
}

inline uint8_t* resizePendingForDirectWrite(
    std::vector<uint8_t>& pending,
    size_t sampleCount,
    AudioSampleFormat format) {
  if (sampleCount == 0 || !canDirectWriteConvertedSamples(format)) return nullptr;
  const size_t bytesPerSample = audioSampleFormatBytes(format);
  const size_t start = pending.size();
  pending.resize(start + sampleCount * bytesPerSample);
  return pending.data() + start;
}

inline void commitPendingDirectWrite(
    std::vector<uint8_t>& pending,
    size_t start,
    size_t actualSampleCount,
    AudioSampleFormat format) {
  if (start > pending.size()) return;
  const size_t bytesPerSample = audioSampleFormatBytes(format);
  pending.resize(start + actualSampleCount * bytesPerSample);
}

inline void appendConvertedSamples(
    const uint8_t* source,
    size_t sampleCount,
    AudioSampleFormat outputFormat,
    std::vector<uint8_t>* pending) {
  if (!source || !pending || sampleCount == 0) return;
  if (outputFormat == AudioSampleFormat::Int24Interleaved) {
    const size_t start = pending->size();
    pending->resize(start + sampleCount * 3);
    for (size_t i = 0; i < sampleCount; ++i) {
      uint32_t value = 0;
      std::memcpy(&value, source + i * sizeof(uint32_t), sizeof(value));
      (*pending)[start + i * 3 + 0] = static_cast<uint8_t>((value >> 8) & 0xff);
      (*pending)[start + i * 3 + 1] = static_cast<uint8_t>((value >> 16) & 0xff);
      (*pending)[start + i * 3 + 2] = static_cast<uint8_t>((value >> 24) & 0xff);
    }
    return;
  }

  const size_t bytesPerSample = audioSampleFormatBytes(outputFormat);
  const size_t byteCount = sampleCount * bytesPerSample;
  pending->insert(pending->end(), source, source + byteCount);
}

}  // namespace twilight::audio::ffmpeg
