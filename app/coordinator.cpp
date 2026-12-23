#include "batch_fabric/batch_fabric.hpp"
#include "batch_fabric/protocol.hpp"
#include "batch_fabric/transport.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

using namespace batch_fabric;

namespace {
BatchPolicy coord_policy() {
  BatchPolicy p;
  p.constraints.budget.max_requests = 8;
  p.constraints.budget.max_input_tokens = 100000;
  p.constraints.budget.max_work = 100000;
  p.constraints.global_max_wait_ns = 1000000;
  p.constraints.minimum_preferred_batch = 1;
  p.wait.global_max_wait_ns = 1000000;
  p.retry.max_attempts = 3;
  return p;
}

// One connection. Frames for a worker come from the dispatcher and from the
// thread that answers the worker, and must not mix.
struct Conn {
  std::unique_ptr<Channel> ch;
  std::mutex send_mu;
  std::thread thread;
  std::atomic<bool> done{false};
  bool recv(FrameMessage& m, Error& e) { return ch->recv(m, e); }
  bool send(const FrameMessage& m, Error& e) {
    std::lock_guard<std::mutex> g(send_mu);
    return ch->send(m, e);
  }
};

void send_ack(Conn& ch, bool ok, ErrorCode code, const std::string& msg) {
  WireAck a;
  a.ok = ok;
  a.code = code;
  a.message = msg;
  FrameMessage fm;
  fm.type = MessageType::ack;
  fm.body = encode_ack(a);
  Error e;
  ch.send(fm, e);
}
}  // namespace

int main(int argc, char** argv) {
  std::uint16_t port = 3090;
  if (argc > 1) port = static_cast<std::uint16_t>(std::atoi(argv[1]));
  BatchFabricConfig cfg;
  cfg.policy = coord_policy();
  BatchFabric fabric(cfg);
  Server server;
  Error err;
  if (!server.bind(port, err)) {
    std::printf("coordinator bind failed: %s\n", err.to_string().c_str());
    return 1;
  }
  std::printf("coordinator listening on %u\n", static_cast<unsigned>(server.port()));
  std::fflush(stdout);

  struct WorkerSlot { std::shared_ptr<Conn> ch; WorkerBootId boot; };
  std::map<WorkerId, WorkerSlot> workers;
  std::mutex mu;
  std::atomic<bool> running{true};
  std::mutex tick_mu;  // a submit and the tick that follows it are one step
  std::mutex wake_mu;
  std::condition_variable wake_cv;
  bool work = false;
  const auto wake = [&] {
    { std::lock_guard<std::mutex> g(wake_mu); work = true; }
    wake_cv.notify_one();
  };

  // A worker whose connection ended gives back what it was running. When the
  // same worker already registered again, its new connection is left alone.
  const auto drop_worker = [&](const WorkerId& w, const WorkerBootId& boot, const std::shared_ptr<Conn>& ch) {
    std::lock_guard<std::mutex> g(mu);
    auto it = workers.find(w);
    if (it == workers.end() || it->second.ch != ch) return;
    workers.erase(it);
    (void)fabric.worker_down(w, boot);
  };

  // Hands the sealed batches to the connected workers, each to the least busy
  // one that can take it. A batch no worker can take now stays sealed and is
  // offered again.
  const auto dispatch_sealed = [&] {
    for (const auto& bid : fabric.sealed()) {
      std::vector<std::pair<std::uint32_t, WorkerId>> order;
      for (const auto& w : fabric.worker_list()) {
        if (w.live && !w.worker.is_null()) order.emplace_back(w.active_batch_count, w.worker);
      }
      std::sort(order.begin(), order.end(), [](const auto& a, const auto& b) {
        return a.first != b.first ? a.first < b.first : a.second.value < b.second.value;
      });
      for (const auto& candidate : order) {
        WorkerSlot slot;
        Result<BatchExecution> pd;
        {
          // One step: a worker that registers again under the same boot in
          // between would be charged with a batch its old connection was sent.
          std::lock_guard<std::mutex> g(mu);
          auto it = workers.find(candidate.second);
          if (it == workers.end()) continue;
          slot = it->second;
          pd = fabric.prepare_dispatch(bid, candidate.second, slot.boot);
        }
        if (!pd.ok()) {
          if (pd.error().code() == ErrorCode::batch_too_large || pd.error().code() == ErrorCode::stale_worker) continue;
          break;  // nothing of it is left to run
        }
        WireDispatch wd;
        wd.exec = pd.move_value();
        FrameMessage df;
        df.type = MessageType::dispatch;
        df.body = encode_dispatch(wd);
        Error se;
        if (!slot.ch->send(df, se)) {
          drop_worker(candidate.second, slot.boot, slot.ch);
          slot.ch->ch->interrupt();
        }
        break;
      }
    }
  };

  // Batches also become ready without a submit: a wait ends, a worker arrives,
  // a failed member is due again.
  std::thread dispatcher([&] {
    while (running) {
      {
        std::lock_guard<std::mutex> g(tick_mu);
        fabric.tick();
      }
      dispatch_sealed();
      std::unique_lock<std::mutex> lk(wake_mu);
      wake_cv.wait_for(lk, std::chrono::milliseconds(10), [&] { return work || !running; });
      work = false;
    }
  });

  const auto stop = [&] {
    running = false;
    wake();
  };

  std::list<std::shared_ptr<Conn>> conns;
  while (running) {
    for (auto it = conns.begin(); it != conns.end();) {
      if ((*it)->done) { (*it)->thread.join(); it = conns.erase(it); } else { ++it; }
    }
    if (!server.wait(50)) continue;  // sees a stop without needing another connection
    Error ae;
    Channel* accepted = server.accept(ae);
    if (!accepted) {
      // One peer that left before it was accepted is no reason to stop.
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      continue;
    }
    auto conn = std::make_shared<Conn>();
    conn->ch.reset(accepted);
    conn->ch->set_send_timeout(5000);
    const auto serve = [&](const std::shared_ptr<Conn>& ch) {
      FrameMessage first;
      Error re;
      if (!ch->recv(first, re)) return;
      if (first.type == MessageType::register_worker) {
        WireRegister reg;
        // Worker 0 is the coordinator's own process.
        if (!decode_register(first.body, reg) || reg.worker.is_null()) return;
        {
          std::lock_guard<std::mutex> g(mu);
          auto earlier = workers.find(reg.worker);
          if (earlier != workers.end()) {
            // What the earlier connection was handed will not be answered here.
            (void)fabric.worker_down(reg.worker, earlier->second.boot);
            earlier->second.ch->ch->interrupt();
          }
          WorkerSlot s;
          s.ch = ch;
          s.boot = reg.boot;
          workers[reg.worker] = s;
          fabric.register_worker(reg.worker, reg.boot, reg.cap);
        }
        wake();
        std::printf("coord: worker %llu boot %llu registered\n",
                    static_cast<unsigned long long>(reg.worker.value),
                    static_cast<unsigned long long>(reg.boot.value));
        std::fflush(stdout);
        while (running) {
          FrameMessage m;
          Error r2;
          if (!ch->recv(m, r2)) {
            std::printf("coord: worker %llu disconnected\n",
                        static_cast<unsigned long long>(reg.worker.value));
            std::fflush(stdout);
            break;
          }
          if (m.type == MessageType::complete) {
            WireComplete wc;
            if (!decode_complete(m.body, wc)) { send_ack(*ch, false, ErrorCode::transport_failure, "bad complete"); continue; }
            auto rr = fabric.complete(wc.completion);
            wake();
            send_ack(*ch, rr.ok(), rr.error().code(), rr.ok() ? std::string("ok") : rr.error().message());
          } else if (m.type == MessageType::shutdown) {
            stop();
          }
        }
        drop_worker(reg.worker, reg.boot, ch);
        wake();
      } else {
        // Driver connection. The very first message was already read as "first";
        // process it, then read subsequent messages at the end of each iteration.
        FrameMessage m = first;
        while (running) {
          if (m.type == MessageType::submit) {
            WireSubmit ws;
            if (!decode_submit(m.body, ws)) { send_ack(*ch, false, ErrorCode::transport_failure, "bad submit"); }
            else {
              Result<SubmitOutcome> sr;
              FormationReport rep;
              {
                std::lock_guard<std::mutex> g(tick_mu);
                sr = fabric.submit(ws.meta);
                if (sr.ok()) rep = fabric.tick();
              }
              wake();
              if (!sr.ok()) { send_ack(*ch, false, sr.error().code(), sr.error().message()); }
              else {
                WireSubmitResp resp;
                resp.request = sr.value().request;
                resp.attempt = sr.value().attempt;
                resp.admission = sr.value().admission;
                resp.reason = sr.value().reason;
                if (!rep.sealed_batches.empty()) resp.batch = rep.sealed_batches.front();
                FrameMessage rfm;
                rfm.type = MessageType::submit;
                rfm.body = encode_submit_resp(resp);
                Error se;
                ch->send(rfm, se);
              }
            }
          } else if (m.type == MessageType::status) {
            WireStatusResp sr;
            sr.stats = fabric.stats();
            FrameMessage rfm;
            rfm.type = MessageType::status_response;
            rfm.body = encode_status_resp(sr);
            Error se;
            ch->send(rfm, se);
          } else if (m.type == MessageType::roll_epoch) {
            WireRollEpoch wr;
            const bool ok = decode_roll_epoch(m.body, wr);
            if (ok) { fabric.roll_epoch(); wake(); }
            send_ack(*ch, ok, ok ? ErrorCode::ok : ErrorCode::transport_failure, ok ? "epoch rolled" : "bad roll_epoch");
          } else if (m.type == MessageType::complete) {
            WireComplete wc;
            if (!decode_complete(m.body, wc)) { send_ack(*ch, false, ErrorCode::transport_failure, "bad complete"); }
            else {
              auto rr = fabric.complete(wc.completion);
              wake();
              send_ack(*ch, rr.ok(), rr.error().code(), rr.ok() ? std::string("ok") : rr.error().message());
            }
          } else if (m.type == MessageType::cancel) {
            WireCancel wc;
            if (!decode_cancel(m.body, wc)) { send_ack(*ch, false, ErrorCode::transport_failure, "bad cancel"); }
            else {
              auto rr = fabric.cancel(wc.request, wc.reason);
              send_ack(*ch, rr.ok(), rr.error().code(), rr.ok() ? std::string("ok") : rr.error().message());
            }
          } else if (m.type == MessageType::shutdown) {
            send_ack(*ch, true, ErrorCode::ok, "shutdown");
            stop();
            return;
          } else {
            send_ack(*ch, false, ErrorCode::unsupported, "unknown message");
          }
          Error r2;
          if (!ch->recv(m, r2)) return;
        }
      }
    };
    try {
      conn->thread = std::thread([serve, conn] {
        try {
          serve(conn);
        } catch (const std::exception& e) {
          std::printf("coord: connection ended: %s\n", e.what());
        }
        conn->ch->interrupt();  // the peer sees the end now, not when the thread is joined
        conn->done = true;
      });
    } catch (const std::system_error&) {
      continue;  // no thread to serve it: the connection closes
    }
    conns.push_back(conn);
  }

  wake();
  dispatcher.join();
  for (auto& c : conns) c->ch->interrupt();
  for (auto& c : conns) c->thread.join();
  return 0;
}