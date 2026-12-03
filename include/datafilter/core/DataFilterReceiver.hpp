#ifndef DATAFILTER_DATAFILTERRECEIVER_HPP_
#define DATAFILTER_DATAFILTERRECEIVER_HPP_

#include "logging/Logging.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "daqdataformats/TimeSlice.hpp"
#include "daqdataformats/TriggerRecord.hpp"
#include "datafilter/TimeSlice_serialization.hpp"
#include "datafilter/bookkeeping_manager.hpp"
#include "datafilter/core/Connections.hpp"
#include "datafilter/core/DataFilterAlgothrims.hpp"
#include "datafilter/core/DataFilterOrganiser.hpp"
#include "datafilter/node_info.hpp"
#include "datafilter/transfer_info.hpp"
#include "iomanager/IOManager.hpp"
#include "iomanager/Receiver.hpp"

namespace dunedaq::datafilter {

using trigger_record_ptr_t = std::unique_ptr<daqdataformats::TriggerRecord>;
using timeslice_ptr_t = std::unique_ptr<daqdataformats::TimeSlice>;

struct DataFilterReceiver {
  Connections cx;
  std::shared_ptr<dunedaq::datafilter::DataFilterOrganiser> organiser;
  dunedaq::datafilter::BookkeepingReceiver *bk_receiver{nullptr};
  dunedaq::datafilter::DataFilterAlgothrims m_alg;

  // Whether to subscribe to tracking lanes (Handshake) for total_tr logs
  bool attach_tracking{true};

  // Runtime state
  std::atomic<bool> started{false};

  // We keep UIDs we registered on, so we can detach cleanly in stop()
  std::vector<std::string> registered_tr_inputs;
  std::vector<std::string> registered_ts_inputs;
  std::vector<std::string> registered_tracking_inputs;

  struct ReceivedTR {
    trigger_record_ptr_t tr;
    std::string src_uid;
    std::size_t total_tr{0};
  };

  std::mutex m_in_mu;
  std::unordered_map<std::string, TransferInfo> m_in_by_src;
  TransferInfo m_in_total;

  // If true => callback ONLY enqueues; caller must call receive_tr()
  // If false (default) => callback forwards to organiser immediately (push
  // mode)
  bool queue_only{false};

  // cooperate with a handshake pull strategy
  bool pull_mode{true};      // send request_next_tr on start/top-up
  size_t prefetch_window{4}; // how many requests to issue initially

  // TR-level parallelism: tr_cb only enqueues; filter_threads workers filter
  // concurrently and results go downstream in arrival order (see emit()).
  std::size_t filter_threads{1};

  DataFilterReceiver(Connections c, std::shared_ptr<DataFilterOrganiser> org,
                     dunedaq::datafilter::BookkeepingReceiver &bk_ref,
                     bool attach_tracking_inputs = true)
      : cx(std::move(c)), organiser(std::move(org)), bk_receiver(&bk_ref),
        attach_tracking(attach_tracking_inputs) {}

  ~DataFilterReceiver() {
    try {
      stop();
    } catch (...) {
      // never throw from a destructor
    }
    TLOG() << "BookkeepingReceiver destroyed";
    // Old alternate shutdown logic, superseded by the stop() call above, kept commented out.
  }

private:
  std::mutex m_q;
  std::condition_variable cv_q;
  std::deque<ReceivedTR> tr_q;
  std::atomic<uint32_t> m_total_tr{0};
  uint32_t m_total_ts{0};
  std::atomic<int64_t> m_last_tr_ns{0};
  std::thread m_heartbeat_thread;
  std::mutex m_hb_mtx;
  std::condition_variable m_hb_cv;

  using clock = std::chrono::steady_clock;
  struct FilterJob {
    uint64_t seq{0};
    trigger_record_ptr_t tr;
    std::string src;
    uint32_t total_tr{0}; // captured at arrival, not at emit
  };
  struct FilterDone {
    trigger_record_ptr_t tr; // nullptr = dropped by filter
    std::string src;
    uint32_t total_tr{0};
    std::size_t bytes{0};
    uint64_t trig_num{0};
    bool has_trig_num{false};
    clock::time_point start;
  };

  // Bounded job queue (2 * filter_threads): a full queue blocks tr_cb, keeping
  // the same backpressure on the IOManager thread as inline filtering.
  std::mutex m_job_mtx;
  std::condition_variable m_job_cv;
  std::deque<FilterJob> m_jobs;
  uint64_t m_next_seq{0};
  bool m_workers_stop{false};
  std::vector<std::jthread> m_workers;

  // Finished TRs waiting for their turn; emitted strictly by seq.
  std::mutex m_emit_mtx;
  std::map<uint64_t, FilterDone> m_done;
  uint64_t m_next_emit{0};

  void filter_worker() {
    while (true) {
      FilterJob job;
      {
        std::unique_lock<std::mutex> lk(m_job_mtx);
        m_job_cv.wait(lk, [this] { return !m_jobs.empty() || m_workers_stop; });
        if (m_jobs.empty())
          return; // stop requested and queue drained
        job = std::move(m_jobs.front());
        m_jobs.pop_front();
      }
      m_job_cv.notify_all(); // wake a tr_cb blocked on a full queue

      FilterDone done{nullptr, std::move(job.src), job.total_tr, 0, 0, false,
                      clock::now()};
      auto &tr = job.tr;
      done.bytes = tr ? tr->get_total_size_bytes() : 0;

      // Capture trigger number before rebuild_trigger_record() may
      // consume the TR (returns nullptr when all fragments are filtered).
      if (tr && !tr->get_fragments_ref().empty()) {
        try {
          done.trig_num = tr->get_fragments_ref().at(0)->get_trigger_number();
          done.has_trig_num = true;
        } catch (...) {}
      }

      const auto rebuild_start = clock::now();
      try {
        done.tr = m_alg.rebuild_trigger_record(tr);
      } catch (const std::exception &e) {
        // A throw here must not stall the in-order emit sequence.
        TLOG() << "DataFilterReceiver: rebuild_trigger_record failed: "
               << e.what() << ", treating TR as dropped";
      }
      const double rebuild_secs =
          std::chrono::duration<double>(clock::now() - rebuild_start).count();
      if (rebuild_secs > 0 && done.bytes > 0) {
        const double rebuild_mbps =
            (static_cast<double>(done.bytes) * 8.0) / rebuild_secs / 1e6;
        TLOG() << "Rebuild processing rate: " << rebuild_mbps << " Mbps";
      }

      std::lock_guard<std::mutex> lk(m_emit_mtx);
      m_done.emplace(job.seq, std::move(done));
      while (!m_done.empty() && m_done.begin()->first == m_next_emit) {
        // A throw must neither kill the worker nor stall later seqs.
        try {
          emit(m_done.begin()->second);
        } catch (const std::exception &e) {
          TLOG() << "DataFilterReceiver: emit failed: " << e.what();
        } catch (...) {
          TLOG() << "DataFilterReceiver: emit failed (unknown exception)";
        }
        m_done.erase(m_done.begin());
        ++m_next_emit;
      }
    }
  }

  // Downstream part of TR processing, called under m_emit_mtx in arrival
  // order, so organiser/TRRewriterSink/BK see the same sequence as before.
  void emit(FilterDone &d) {
    const auto &org = organiser;
    const std::size_t bytes = d.bytes;

    // measure organiser processing time
    const auto org_start = clock::now();

    if (d.tr) {
      // Push mode (default): forward immediately to organiser
      org->accepted_trigger_record2(d.tr, d.total_tr);
    } else {
      TLOG() << "DataFilterReceiver: TR dropped by filter"
             << " (all WIBEth fragments below ADC threshold)";
      if (d.has_trig_num && bk_receiver)
        bk_receiver->record_filtered_trigger(d.trig_num);
      // Notify FRW with total_tr=0 so it does not wait for TR data
      // that will never arrive.  TRRewriterSink sends write_tr(0) and
      // returns without sending TR payload.
      trigger_record_ptr_t null_tr;
      org->accepted_trigger_record2(null_tr, 0);
    }

    const auto org_end = clock::now();

    const double org_secs =
        std::chrono::duration_cast<std::chrono::duration<double>>(org_end -
                                                                  org_start)
            .count();

    if (org_secs > 0 && bytes > 0) {
      const double org_mbps =
          (static_cast<double>(bytes) * 8.0) / org_secs / 1e6;
      TLOG() << "Organiser processing rate: " << org_mbps << " Mbps";
    }

    // one-for-one top-up: always request next TR, even if this one
    // was dropped, because we consumed one pipeline slot
    if (pull_mode && org) {
      try {
        org->request_next_tr();
      } catch (const std::exception &e) {
        TLOG() << "Top-up request_next_tr failed: " << e.what();
      }
    }

    // total processing time (filter start -> emitted; excludes queue wait)
    const double total_secs =
        std::chrono::duration<double>(clock::now() - d.start).count();

    if (total_secs > 0 && bytes > 0) {
      const double total_mbps =
          (static_cast<double>(bytes) * 8.0) / total_secs / 1e6;
      TLOG() << "Total processing rate (througput rate): " << total_mbps
             << " Mbps";

      // Update your EWMA here for the real transfer rate
      std::lock_guard<std::mutex> lk(m_in_mu);
      update_ewma(total_mbps, m_in_by_src[d.src]);
      update_ewma(total_mbps, m_in_total);
      TLOG() << "EWMA processing rate: "
             << m_in_total.ewma_mbps.load(std::memory_order_relaxed)
             << " Mbps";

      if (bk_receiver) {
        bk_receiver->set_transfer_rate_in(
            m_in_total.ewma_mbps.load(std::memory_order_relaxed));
      }
    }
  }

public:
  // Start: register callbacks on all TR inputs (and tracking inputs if enabled)
  void start() {
    if (started.exchange(true)) {
      TLOG() << "DataFilterReceiver.start(): already started";
      return;
    }

    // Wiring diagnostics
    TLOG() << "BK RX UID: "
           << (cx.bk_inputs.empty() ? std::string("BK input is not defined")
                                    : cx.bk_inputs.front());
    TLOG() << "BK TX UID: "
           << (cx.bk_outputs.empty() ? std::string("BK output is not defined.")
                                     : cx.bk_outputs.front());

    if (bk_receiver) {
      auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(3);
      while (
          !bk_receiver->callback_registered.load(std::memory_order_acquire)) {
        if (std::chrono::steady_clock::now() > deadline) {
          TLOG()
              << "WARN: bookkeeping callback not registered yet; proceeding.";
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
    }

    if (cx.tr_tracking_rx.empty())
      TLOG() << "Tracking UIDs: <none>";
    else
      for (auto &tuid : cx.tr_tracking_rx)
        TLOG_DEBUG(5) << "Tracking UID: " << tuid;

    // if (organiser)
    // organiser->df_data_ready();

    // subscribe to tracking lanes to log/control total_tr info
    if (attach_tracking && !cx.tr_tracking_rx.empty()) {
      for (const auto &tuid : cx.tr_tracking_rx) {
        try {
          TLOG() << "tuid >>>>>>>>>>>>>>>>" << tuid;
          auto track_rx =
              dunedaq::get_iom_receiver<dunedaq::datafilter::Handshake>(tuid);

          // type-safe function
          std::function<void(dunedaq::datafilter::Handshake)> track_cb =
              [&](dunedaq::datafilter::Handshake msg) {
                if (msg.msg_id == "next_tr") {
                  m_total_tr = msg.total_tr;
                  TLOG() << "msg.total_tr =======> " << msg.total_tr;
                } else if (msg.msg_id == "next_ts") {
                  m_total_ts = static_cast<uint32_t>(msg.total_tr);
                  TLOG() << "DataFilterReceiver: next_ts total=" << m_total_ts;
                  // Reset the once-flag on TSRewriterSink so it sends
                  // "write_ts" ctrl exactly once for this new TS cycle.
                  if (organiser && organiser->ts_writer) {
                    organiser->ts_writer->reset_ctrl_flag();
                  }
                } else {
                  organiser->request_next_tr();
                }
                TLOG_DEBUG(5)
                    << "datafilter: TR receiver callback: " << msg.msg_id;
              };

          track_rx->add_callback(track_cb);
          registered_tracking_inputs.push_back(tuid);
          TLOG() << "DataFilterReceiver: tracking attached to " << tuid;
        } catch (const std::exception &e) {
          TLOG() << "DataFilterReceiver: failed to attach tracking to " << tuid
                 << " : " << e.what();
        }
      }
    }

    // Filter workers must exist before any TR callback can enqueue.
    {
      std::lock_guard<std::mutex> lk(m_job_mtx);
      m_workers_stop = false;
    }
    for (std::size_t i = 0; i < std::max<std::size_t>(1, filter_threads); ++i)
      m_workers.emplace_back([this] { filter_worker(); });
    TLOG() << "DataFilterReceiver: " << m_workers.size() << " filter worker(s)";

    // Subscribe to all TR inputs and forward-on-arrival
    if (cx.tr_data_rx.empty()) {
      TLOG() << "DataFilterReceiver.start(): no TR inputs configured";
    }

    for (const auto &ruid : cx.tr_data_rx) {
      try {
        auto tr_rx = dunedaq::get_iom_receiver<trigger_record_ptr_t>(ruid);

        // Forward every TR to the filter workers; total_tr is captured here,
        // at arrival, so a later next_tr handshake cannot change it.
        auto tr_cb = [this, src = ruid](trigger_record_ptr_t &tr) {
          m_last_tr_ns.store(
              std::chrono::steady_clock::now().time_since_epoch().count(),
              std::memory_order_relaxed);

          if (queue_only) {
            // Queue mode: enqueue and notify; caller will consume via
            // receive_tr()
            {
              std::lock_guard<std::mutex> lk(m_q);
              tr_q.push_back(ReceivedTR{std::move(tr), src, m_total_tr.load()});
            }
            cv_q.notify_one();
            return;
          }

          {
            std::unique_lock<std::mutex> lk(m_job_mtx);
            m_job_cv.wait(lk, [this] {
              return m_jobs.size() < 2 * m_workers.size() || m_workers_stop;
            });
            if (m_workers_stop) {
              TLOG() << "DataFilterReceiver: TR arrived after stop, dropped";
              return;
            }
            m_jobs.push_back(
                FilterJob{m_next_seq++, std::move(tr), src, m_total_tr.load()});
          }
          m_job_cv.notify_all();
          // Forward immediately (total_tr=0 in no-pull mode)
          // org->accepted_trigger_record2(tr, /*total_tr*/ 0);
          // org->request_next_tr();
        };

        tr_rx->add_callback(tr_cb);
        registered_tr_inputs.push_back(ruid);
        TLOG_DEBUG(5) << "DataFilterReceiver: TR input attached to " << ruid;
      } catch (const std::exception &e) {
        TLOG() << "DataFilterReceiver: failed to attach TR input to " << ruid
               << " : " << e.what();
      }
    }

    // Subscribe to all TS inputs and forward-on-arrival
    for (const auto &ruid : cx.ts_data_rx) {
      try {
        auto ts_rx = dunedaq::get_iom_receiver<timeslice_ptr_t>(ruid);

        auto ts_cb = [org = organiser, this, src = ruid](timeslice_ptr_t &ts) {
          using clock = std::chrono::steady_clock;
          const auto t0 = clock::now();
          const std::size_t bytes = ts ? ts->get_total_size_bytes() : 0;

          // Pass through to organiser (no TS algorithm yet)
          org->accepted_timeslice(ts, m_total_ts);

          // Pull-mode top-up: request next TS batch after each one is
          // forwarded.
          if (pull_mode && org) {
            try {
              org->request_next_ts();
            } catch (const std::exception &e) {
              TLOG() << "TS top-up request_next_ts failed: " << e.what();
            }
          }

          const auto t1 = clock::now();
          const double secs =
              std::chrono::duration_cast<std::chrono::duration<double>>(t1 - t0)
                  .count();
          if (secs > 0 && bytes > 0) {
            const double mbps = (static_cast<double>(bytes) * 8.0) / secs / 1e6;
            std::lock_guard<std::mutex> lk(m_in_mu);
            update_ewma(mbps, m_in_by_src[src]);
            update_ewma(mbps, m_in_total);
            TLOG() << "TS processing rate: " << mbps << " Mbps";
            TLOG() << "TS EWMA processing rate: "
                   << m_in_total.ewma_mbps.load(std::memory_order_relaxed)
                   << " Mbps";
          }
        };

        ts_rx->add_callback(ts_cb);
        registered_ts_inputs.push_back(ruid);
        TLOG_DEBUG(5) << "DataFilterReceiver: TS input attached to " << ruid;
      } catch (const std::exception &e) {
        TLOG() << "DataFilterReceiver: failed to attach TS input to " << ruid
               << " : " << e.what();
      }
    }

    // Safe only once all callbacks are registered: TRD sends data only
    // after receiving "next_tr", so nothing can arrive before this point.
    organiser->request_next_tr();

    if (pull_mode && prefetch_window > 0 && organiser) {
      organiser->request_next_tr(prefetch_window);
    }

    // Heartbeat: re-send bootstrap requests if no TR arrives for 30 s.
    // Recovers from lost requests caused by TRD stop/restart mid-run.
    m_last_tr_ns.store(
        std::chrono::steady_clock::now().time_since_epoch().count(),
        std::memory_order_relaxed);
    m_heartbeat_thread = std::thread([this] {
      constexpr int64_t kTimeoutNs = 30LL * 1'000'000'000LL;
      while (true) {
        {
          std::unique_lock<std::mutex> lk(m_hb_mtx);
          m_hb_cv.wait_for(lk, std::chrono::seconds(5),
                           [this] { return !started.load(); });
        }
        if (!started.load())
          break;
        if (!pull_mode || !organiser)
          continue;
        const int64_t now =
            std::chrono::steady_clock::now().time_since_epoch().count();
        if ((now - m_last_tr_ns.load(std::memory_order_relaxed)) > kTimeoutNs) {
          TLOG() << "DataFilterReceiver: no TR for 30s, re-sending bootstrap";
          try {
            organiser->request_next_tr();
            if (prefetch_window > 0)
              organiser->request_next_tr(prefetch_window);
          } catch (...) {
          }
          // Reset timer to avoid repeated spam before TRD responds.
          m_last_tr_ns.store(now, std::memory_order_relaxed);
        }
      }
    });

    TLOG_DEBUG(5) << "DataFilterReceiver.start(): done; TR inputs="
                  << registered_tr_inputs.size()
                  << " TS inputs=" << registered_ts_inputs.size()
                  << " tracking inputs=" << registered_tracking_inputs.size();
  }

private:
  bool wait_and_pop(ReceivedTR &out) {
    std::unique_lock<std::mutex> lk(m_q);
    cv_q.wait(lk, [this] { return !tr_q.empty() || !started.load(); });
    if (!started.load() && tr_q.empty())
      return false;
    out = std::move(tr_q.front());
    tr_q.pop_front();
    return true;
  }

  bool wait_and_pop(ReceivedTR &out, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lk(m_q);
    if (!cv_q.wait_for(lk, timeout,
                       [this] { return !tr_q.empty() || !started.load(); }))
      return false; // timeout
    if (!started.load() && tr_q.empty())
      return false;
    out = std::move(tr_q.front());
    tr_q.pop_front();
    return true;
  }

public:
  // Stop: detach callbacks from all previously registered inputs
  void stop() {
    if (!started.exchange(false)) {
      TLOG_DEBUG(5) << "DataFilterReceiver.stop(): not started";
      return;
    }
    m_hb_cv.notify_all();
    if (m_heartbeat_thread.joinable())
      m_heartbeat_thread.join();
    // Removed m_in_tick join logic, kept commented out.
    // Detach TR input callbacks
    for (const auto &ruid : registered_tr_inputs) {
      try {
        auto tr_rx = dunedaq::get_iom_receiver<trigger_record_ptr_t>(ruid);
        tr_rx->remove_callback();
        TLOG_DEBUG(6) << "DataFilterReceiver: TR input detached from " << ruid;
      } catch (const std::exception &e) {
        TLOG() << "DataFilterReceiver: detach TR input failed for " << ruid
               << " : " << e.what();
      }
    }
    registered_tr_inputs.clear();

    // No more TRs can arrive: let the workers drain the queue (BK expects
    // those TRs), then join.
    {
      std::lock_guard<std::mutex> lk(m_job_mtx);
      m_workers_stop = true;
    }
    m_job_cv.notify_all();
    m_workers.clear(); // jthread joins on destruction

    // Detach TS input callbacks
    for (const auto &ruid : registered_ts_inputs) {
      try {
        auto ts_rx = dunedaq::get_iom_receiver<timeslice_ptr_t>(ruid);
        ts_rx->remove_callback();
        TLOG_DEBUG(6) << "DataFilterReceiver: TS input detached from " << ruid;
      } catch (const std::exception &e) {
        TLOG() << "DataFilterReceiver: detach TS input failed for " << ruid
               << " : " << e.what();
      }
    }
    registered_ts_inputs.clear();

    // Detach tracking input callbacks
    for (const auto &tuid : registered_tracking_inputs) {
      try {
        auto track_rx =
            dunedaq::get_iom_receiver<dunedaq::datafilter::Handshake>(tuid);
        track_rx->remove_callback(); // no-op if not supported / not set
        TLOG_DEBUG(5) << "DataFilterReceiver: tracking detached from " << tuid;
      } catch (const std::exception &e) {
        TLOG() << "DataFilterReceiver: detach tracking failed for " << tuid
               << " : " << e.what();
      }
    }
    registered_tracking_inputs.clear();

    // Unblock any waiting receivers
    {
      std::lock_guard<std::mutex> lk(m_q);
    }
    cv_q.notify_all();

    TLOG_DEBUG(5) << "DataFilterReceiver.stop(): done";
  }
};

} // namespace dunedaq::datafilter
#endif
