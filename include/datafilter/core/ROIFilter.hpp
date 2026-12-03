#ifndef DATAFILTER_CORE_ROIFILTER_HPP_
#define DATAFILTER_CORE_ROIFILTER_HPP_

#include <algorithm>
#include <array>
#include <bitset>
#include <cstdint>
#include <span>
#include <vector>

#include "daqdataformats/Fragment.hpp"
#include "fddetdataformats/WIBEthFrame.hpp"

namespace dunedaq::datafilter {

// Ported from https://github.com/DUNE/duneana/tree/develop/duneana/2DROIAna
// (ROIAna_module.cc/ROIProd_module.cc, 2026.10.09 version):
// per-channel median + peak-deviation region-of-interest detector,
// not over a full LArSoft readout window
// like the original -- see ProcessROIWide() (per WIBEth fragment)
// and ProcessROIFrame() (per single frame).
struct ROIFilter {
  using WIBEthFrame = fddetdataformats::WIBEthFrame;
  static constexpr int s_nch = WIBEthFrame::s_num_channels;
  static constexpr int s_nts = WIBEthFrame::s_time_samples_per_frame;
  using roi_t = std::bitset<s_nch>; // bit c set = channel c in ROI

  uint16_t roi_peak_threshold{0}; // duneana: fROI_Peak
  uint16_t roi_channel_window{0}; // duneana: fROI_CH

  // True if `charges`' max/min deviation from their own median exceeds
  // roi_peak_threshold. Reorders `charges` (nth_element for the median).
  // Integer math gives the same result as duneana's float version.
  inline bool is_peak(std::span<uint16_t> charges) const {
    const auto [mn, mx] = std::ranges::minmax(charges);
    auto mid = charges.begin() + charges.size() / 2;
    std::nth_element(charges.begin(), mid, charges.end());
    const int median = *mid;
    return median - mn > roi_peak_threshold || mx - median > roi_peak_threshold;
  }

  // Shared by ProcessROIWide/ProcessROIFrame: flags `channel` (dilating
  // +/-roi_channel_window, clamped to [0, s_num_channels-1]) in `ret`.
  inline void flag_channel(int channel, roi_t &ret) const {
    const int lo = std::max(0, channel - static_cast<int>(roi_channel_window));
    const int hi = std::min(s_nch - 1, channel + static_cast<int>(roi_channel_window));
    for (int c = lo; c <= hi; ++c) {
      ret.set(c);
    }
  }

  // Ported from ProcessROIWide (ROIAna_module.cc:152-197 / ROIProd_module.cc:
  // 177-222): for each of a fragment's 64 channels, median across all
  // samples in the fragment (every frame), then is_peak() against that
  // median -- see ProcessROIFrame() for the per-frame variant.
  // With any_only, returns at the first flagged channel (keep/drop only).
  inline roi_t ProcessROIWide(const daqdataformats::Fragment &frag, bool any_only = false) const {
    roi_t ret;
    const auto *payload = static_cast<const uint8_t *>(frag.get_data());
    const std::size_t n_frames = frag.get_data_size() / sizeof(WIBEthFrame);
    if (n_frames == 0) {
      return ret;
    }

    // Unpack once, frame-major (matches the frame memory layout), into
    // per-channel rows: adc[ch * n + fi * s_nts + sample].
    const std::size_t n = n_frames * s_nts;
    std::vector<uint16_t> adc(s_nch * n);
    for (std::size_t fi = 0; fi < n_frames; ++fi) {
      const auto *frame = reinterpret_cast<const WIBEthFrame *>(payload + fi * sizeof(WIBEthFrame));
      for (int sample = 0; sample < s_nts; ++sample) {
        for (int ch = 0; ch < s_nch; ++ch) {
          adc[ch * n + fi * s_nts + sample] = frame->get_adc(ch, sample);
        }
      }
    }

    for (int ch = 0; ch < s_nch; ++ch) {
      if (is_peak(std::span(adc).subspan(ch * n, n))) {
        flag_channel(ch, ret);
        if (any_only) {
          return ret;
        }
      }
    }
    return ret;
  }

  // Per-frame ROI decision: like ProcessROIWide, but the median/deviation
  // for each channel is computed over just this one frame's 64 samples,
  // not every frame in the fragment. Used by frame-level ROI filtering.
  inline roi_t ProcessROIFrame(const WIBEthFrame &frame, bool any_only = false) const {
    roi_t ret;
    std::array<std::array<uint16_t, s_nts>, s_nch> adc;
    for (int sample = 0; sample < s_nts; ++sample) {
      for (int ch = 0; ch < s_nch; ++ch) {
        adc[ch][sample] = frame.get_adc(ch, sample);
      }
    }

    for (int ch = 0; ch < s_nch; ++ch) {
      if (is_peak(adc[ch])) {
        flag_channel(ch, ret);
        if (any_only) {
          return ret;
        }
      }
    }
    return ret;
  }
};

} // namespace dunedaq::datafilter

#endif // DATAFILTER_CORE_ROIFILTER_HPP_
