// Defects found in audits: batch membership, waits, execution, state files,
// the wire format, the coordinator and the command line. Each scenario stands
// alone; naming one on the command line runs only that one.
#include "batch_fabric/batch_fabric.hpp"
#include "batch_fabric/persistence.hpp"
#include "testfw.hpp"

// The coordinator runs inside this process, on the loopback address.
#define main coordinator_main
#include "../app/coordinator.cpp"
#undef main

#include <fstream>
#include <functional>
#include <iterator>
#include <stdexcept>
#include <string>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif
#ifdef __linux__
#include <unistd.h>
#endif

#define NEED(cond)                                                              \
  do {                                                                          \
    testfw::g_checks.fetch_add(1);                                              \
    if (!(cond)) {                                                              \
      testfw::report_fail(__FILE__, __LINE__, #cond);                           \
      return;                                                                   \
    }                                                                           \
  } while (0)

namespace {

using Members = std::vector<MemberResult>;
constexpr TimePoint k_ms = 1000000;

void give_up(const char* why) {
  std::printf("  [FAIL] %s\n", why);
  std::fflush(stdout);
  std::_Exit(1);
}

RequestMetadata meta(const std::string& rev, TenantId tenant, std::uint64_t work = 100) {
  RequestMetadata m;
  m.tenant = tenant;
  m.descriptor.model = ModelIdentity("m");
  m.descriptor.revision = ModelRevision(rev);
  m.descriptor.phase = Phase::prefill;
  m.descriptor.shape = ShapeKey("s1");
  m.tokens.input = 10;
  m.tokens.output = 5;
  m.work.value = work;
  return m;
}

// Seals a forming batch as soon as its bucket is drained.
BatchPolicy base_policy() {
  BatchPolicy p;
  p.constraints.budget.max_requests = 8;
  p.constraints.global_max_wait_ns = k_ms;
  p.wait.global_max_wait_ns = k_ms;
  return p;
}
// Keeps a batch forming until its max wait (1 ms) has elapsed.
BatchPolicy holding_policy() {
  BatchPolicy p = base_policy();
  p.constraints.minimum_preferred_batch = 8;
  return p;
}

ExecutorCapability local_cap() {
  ExecutorCapability c;
  c.worker = WorkerId(0);
  c.backend = Backend::cpu;
  return c;
}

class FunctionExecutor final : public IExecutor {
 public:
  using Run = std::function<Result<Members>(const BatchExecution&)>;
  explicit FunctionExecutor(Run run) : run_(std::move(run)) {}
  std::string name() const override { return "function"; }
  const ExecutorCapability& capability() const override { return cap_; }
  Result<Members> execute(const BatchExecution& batch) override { return run_(batch); }
  bool cancel(const BatchId&) noexcept override {
    ++cancels;
    if (on_cancel) on_cancel();
    return true;
  }
  static Members all(const BatchExecution& b) {
    Members out;
    for (const auto& m : b.members) out.push_back(MemberResult{m.request, m.attempt, "ok"});
    return out;
  }
  std::atomic<int> cancels{0};
  std::function<void()> on_cancel;

 private:
  ExecutorCapability cap_ = local_cap();
  Run run_;
};

struct Rig {
  std::shared_ptr<SimulatedClock> clock;
  std::unique_ptr<BatchFabric> fabric;
  explicit Rig(const BatchPolicy& policy, TimePoint start = 0) : clock(std::make_shared<SimulatedClock>(start)) {
    BatchFabricConfig cfg;
    cfg.policy = policy;
    cfg.clock = clock;
    fabric = std::make_unique<BatchFabric>(cfg);
  }
  BatchFabric& f() { return *fabric; }
  RequestId submit(const RequestMetadata& m) {
    auto r = fabric->submit(m);
    return r.ok() ? r.value().request : RequestId();
  }
  RequestSnapshotEntry request(const RequestId& id) {
    for (const auto& e : fabric->snapshot().requests) if (e.request == id) return e;
    return RequestSnapshotEntry{};
  }
  BatchSnapshotEntry batch(const BatchId& id) {
    for (const auto& e : fabric->snapshot().batches) if (e.batch == id) return e;
    return BatchSnapshotEntry{};
  }
  std::vector<BatchId> batches_in(BatchState s) {
    std::vector<BatchId> out;
    for (const auto& e : fabric->snapshot().batches) if (e.state == s) out.push_back(e.batch);
    return out;
  }
  bool run(const BatchId& id) { CpuExecutor exec(local_cap()); return fabric->dispatch_and_run(id, exec).ok(); }
};

BatchCompletion completion_for(const BatchExecution& exec, std::uint64_t worker) {
  BatchCompletion c;
  c.worker = WorkerId(worker);
  c.boot = WorkerBootId(1);
  c.epoch = exec.epoch;
  c.generation = exec.generation;
  c.batch = exec.batch;
  return c;
}
MemberCompletion outcome(const MemberWork& m, CompletionStatus status) {
  MemberCompletion mc;
  mc.request = m.request;
  mc.attempt = m.attempt;
  mc.status = status;
  return mc;
}
ExecutorCapability remote_cap(std::uint64_t worker) {
  ExecutorCapability c;
  c.worker = WorkerId(worker);
  return c;
}

const char* const k_state = "_bf_regression.bfstate";

// ----- membership and waits -----

void s_moved_members_keep_their_outcome() {
  BatchPolicy p = base_policy();
  p.merge.max_merges_per_cycle = 0;
  {
    Rig rig(p);
    const RequestId first = rig.submit(meta("r", TenantId(1)));
    for (int i = 0; i < 3; ++i) rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    CHECK(rig.f().cancel(first, CancellationReason::client_request).ok());
    NEED(rig.f().split(rep.sealed_batches.front(), SplitReason::policy).ok());
    for (const auto& id : rig.batches_in(BatchState::sealed)) CHECK(rig.run(id));
    CHECK_EQ(rig.batches_in(BatchState::completed).size(), 2);
  }
  Rig rig(p);
  rig.submit(meta("r", TenantId(1)));
  auto a = rig.f().tick();
  const RequestId gone = rig.submit(meta("r", TenantId(1)));
  auto b = rig.f().tick();
  NEED(a.sealed_batches.size() == 1 && b.sealed_batches.size() == 1);
  CHECK(rig.f().cancel(gone, CancellationReason::client_request).ok());
  auto merged = rig.f().merge(a.sealed_batches.front(), b.sealed_batches.front(), MergeReason::policy);
  NEED(merged.ok());
  CHECK(rig.run(merged.value()));
  CHECK(rig.batch(merged.value()).state == BatchState::completed);
}

void s_merging_keeps_a_tenants_share() {
  BatchPolicy p = base_policy();
  p.fairness.max_contribution_per_batch = 2;
  Rig rig(p);
  for (int i = 0; i < 4; ++i) rig.submit(meta("r", TenantId(1)));
  for (int i = 0; i < 4; ++i) { rig.f().tick(); rig.clock->advance(2 * k_ms); }
  const auto sealed = rig.batches_in(BatchState::sealed);
  CHECK_EQ(sealed.size(), 2);
  for (const auto& id : sealed) CHECK_EQ(rig.batch(id).member_count, 2);
}

void s_a_member_of_a_half_finished_batch_can_be_cancelled() {
  Rig rig(base_policy());
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), remote_cap(5)).ok());
  rig.submit(meta("r", TenantId(1)));
  const RequestId second = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
  NEED(pd.ok() && pd.value().members.size() == 2);
  auto c = completion_for(pd.value(), 5);
  c.members.push_back(outcome(pd.value().members[0], CompletionStatus::success));
  CHECK(rig.f().complete(c).ok());
  CHECK(rig.f().cancel(second, CancellationReason::client_request).ok());
  CHECK(rig.request(second).state == RequestState::cancelled);
}

void s_a_batch_nothing_fits_into_is_sealed() {
  BatchPolicy p;
  p.constraints.budget.max_input_tokens = 100;  // and no wait limit at all
  Rig rig(p);
  RequestMetadata large = meta("r", TenantId(1)), narrow = meta("r", TenantId(1));
  large.tokens.input = 90;
  narrow.tokens.input = 20;
  rig.submit(large);
  rig.submit(narrow);
  CHECK_EQ(rig.f().tick().sealed_batches.size(), 1);
}

void s_every_wait_limit_holds() {
  BatchPolicy by_policy = holding_policy(), by_class = holding_policy();
  by_policy.constraints.global_max_wait_ns = 0;
  by_class.constraints.global_max_wait_ns = by_class.wait.global_max_wait_ns = 0;
  by_class.constraints.latency_waits_ns[LatencyClass::batch] = k_ms;
  for (const BatchPolicy& p : {by_policy, by_class}) {
    Rig rig(p);
    rig.submit(meta("r", TenantId(1)));
    CHECK(rig.f().tick().sealed_batches.empty());
    rig.clock->advance(2 * k_ms);
    CHECK_EQ(rig.f().tick().sealed_batches.size(), 1);
  }
}

void s_a_late_member_keeps_its_wait() {
  BatchPolicy p = holding_policy();
  p.fairness.max_outstanding_per_tenant = 100;
  Rig rig(p);
  rig.submit(meta("r", TenantId(1)));
  const RequestId deferred = rig.submit(meta("r", TenantId(1)));
  rig.f().tick();
  rig.clock->advance(k_ms);
  auto first = rig.f().tick();
  NEED(first.sealed_batches.size() == 1);
  rig.clock->advance(k_ms / 2);
  rig.submit(meta("r", TenantId(2)));
  CHECK(rig.f().tick().sealed_batches.empty());
  CHECK(rig.run(first.sealed_batches.front()));  // the first tenant is under its cap again
  rig.f().tick();
  CHECK(rig.request(deferred).state == RequestState::batched);  // it has waited longer than 1 ms
}

void s_a_retry_does_not_hide_a_batch() {
  Rig rig(base_policy());
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), remote_cap(5)).ok());
  const RequestId id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
  NEED(pd.ok());
  auto c = completion_for(pd.value(), 5);
  c.members.push_back(outcome(pd.value().members[0], CompletionStatus::non_retryable_failure));
  CHECK(rig.f().complete(c).ok());
  CHECK(rig.f().retry(id).ok());
  CHECK_EQ(rig.f().tick().sealed_batches.size(), 1);
}

void s_a_batch_fits_a_worker_in_every_measure() {
  ExecutorCapability narrow = remote_cap(5);
  narrow.max_tokens = 20;  // a request has 15
  const auto all_can_go = [](Rig& rig, std::size_t members) {
    for (const auto& id : rig.f().sealed()) {
      auto pd = rig.f().prepare_dispatch(id, WorkerId(5), WorkerBootId(1));
      CHECK(pd.ok());
      if (pd.ok()) members -= pd.value().members.size();
    }
    CHECK_EQ(members, 0);
  };
  Rig rig(base_policy());
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), narrow).ok());
  for (int i = 0; i < 2; ++i) { rig.submit(meta("r", TenantId(1))); (void)rig.f().tick(); }
  CHECK_EQ(rig.f().stats().batches_merged, 0);
  all_can_go(rig, 2);

  Rig late(base_policy());  // the batch is there before the worker
  for (int i = 0; i < 3; ++i) late.submit(meta("r", TenantId(1)));
  NEED(late.f().tick().sealed_batches.size() == 1);
  NEED(late.f().register_worker(WorkerId(5), WorkerBootId(1), narrow).ok());
  (void)late.f().tick();
  all_can_go(late, 3);
}

void s_a_retry_keeps_the_headroom() {
  BatchPolicy p = base_policy();
  p.retry.retry_deadline_gap_ns = 5 * k_ms;
  Rig rig(p, k_ms);
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), remote_cap(5)).ok());
  RequestMetadata m = meta("r", TenantId(1));
  m.deadline.absolute_ns = 10 * k_ms;
  const RequestId id = rig.submit(m);
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
  NEED(pd.ok());
  rig.clock->set(8 * k_ms);
  BatchCompletion c = completion_for(pd.value(), 5);
  c.members.push_back(outcome(pd.value().members.front(), CompletionStatus::retryable_failure));
  NEED(rig.f().complete(c).ok());
  CHECK(rig.request(id).state == RequestState::failed);  // 2 ms are left, 5 are needed
  CHECK(!rig.f().retry(id).ok());
  CHECK_EQ(rig.request(id).attempt_number, 1);
}

void s_reports_are_filled_in() {
  BatchPolicy p = base_policy();
  Rig rig(p);
  ExecutorCapability narrow = remote_cap(5);
  narrow.max_batch_size = 2;
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), narrow).ok());
  RequestId id;
  for (int i = 0; i < 4; ++i) id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  CHECK_EQ(rep.split_batches.size(), 2);
  CHECK_EQ(rig.f().stats().batches_formed, 1);
  NEED(rep.sealed_batches.size() == 2);
  CHECK(rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1)).ok());
  for (const auto& w : rig.f().worker_list()) if (w.worker == WorkerId(5)) CHECK_EQ(w.active_batch_count, 1);
  bool seal = false, split = false, worker = false;
  for (const auto& e : rig.f().explain(id).entries) {
    seal = seal || e.category == "seal";
    split = split || e.category == "split";
    worker = worker || e.category == "worker";
  }
  CHECK(seal && split && worker);
}

// ----- execution -----

void s_a_running_batch_blocks_nobody() {
  Rig rig(base_policy());
  const RequestId id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  FunctionExecutor exec([&](const BatchExecution& b) {
    std::atomic<bool> done{false};
    std::thread other([&] { (void)rig.f().cancel(id, CancellationReason::client_request); done = true; });
    for (int i = 0; i < 200 && !done; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    if (!done) give_up("a request cannot be cancelled while its batch runs");
    other.join();
    return Result<Members>::ok(FunctionExecutor::all(b));
  });
  CHECK(rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
  CHECK_EQ(exec.cancels.load(), 1);  // nobody waited for the batch any more
  CHECK(rig.request(id).state == RequestState::cancelled);
  CHECK(rig.batch(rep.sealed_batches.front()).state == BatchState::completed);
}

void s_an_executor_told_to_stop_can_use_the_runtime() {
  Rig rig(base_policy());
  const RequestId id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  std::atomic<bool> done{false};
  bool answered = false;
  std::thread user;
  FunctionExecutor exec([&](const BatchExecution& b) {
    (void)rig.f().cancel(id, CancellationReason::client_request);
    return Result<Members>::ok(FunctionExecutor::all(b));
  });
  exec.on_cancel = [&] {
    user = std::thread([&] { (void)rig.f().stats(); done = true; });
    for (int i = 0; i < 200 && !done; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    answered = done;
  };
  CHECK(rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
  NEED(user.joinable());
  user.join();
  CHECK(answered);  // cancel() was called with the runtime's lock held
}

void s_a_run_waits_for_a_cancel_in_its_executor() {
  Rig rig(base_policy());
  const RequestId id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  std::atomic<bool> inside{false}, left{false};
  std::thread canceller;
  FunctionExecutor exec([&](const BatchExecution& b) {
    canceller = std::thread([&] { (void)rig.f().cancel(id, CancellationReason::client_request); });
    while (!inside) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return Result<Members>::ok(FunctionExecutor::all(b));
  });
  exec.on_cancel = [&] {
    inside = true;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    left = true;
  };
  (void)rig.f().dispatch_and_run(rep.sealed_batches.front(), exec);
  CHECK(left);  // the caller may destroy the executor now
  NEED(canceller.joinable());
  canceller.join();
}

void s_an_executor_that_fails_loses_nothing() {
  Rig rig(base_policy());
  const RequestId id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  FunctionExecutor silent([](const BatchExecution&) { return Result<Members>::ok({}); });
  (void)rig.f().dispatch_and_run(rep.sealed_batches.front(), silent);
  CHECK(rig.request(id).state == RequestState::eligible);
  CHECK_EQ(rig.request(id).attempt_number, 2);
  rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  FunctionExecutor thrower([](const BatchExecution&) -> Result<Members> { throw std::runtime_error("lost the device"); });
  CHECK(!rig.f().dispatch_and_run(rep.sealed_batches.front(), thrower).ok());
  CHECK_EQ(rig.request(id).attempt_number, 3);
}

void s_a_lesser_device_does_not_support_a_batch() {
  ModelDescriptor d = meta("r", TenantId(1)).descriptor;
  d.device.compute_major = 12;
  d.device.min_memory_bytes = 1000;
  ExecutorCapability cap = local_cap();
  cap.device.compute_major = 9;
  cap.device.min_memory_bytes = 1000;
  CHECK(!cap.supports(d, 1, 1, 1, 1));
  cap.device.compute_major = 12;
  CHECK(cap.supports(d, 1, 1, 1, 1));
  cap.device.min_memory_bytes = 999;
  CHECK(!cap.supports(d, 1, 1, 1, 1));
  // Nor does another kind of device, whatever its numbers are.
  d = meta("r", TenantId(1)).descriptor;
  d.backend = Backend::unknown;
  cap.backend = Backend::cuda;
  cap.device.backend = Backend::cuda;
  cap.device.compute_major = 12;
  CHECK(cap.supports(d, 1, 1, 1, 1));  // it names no device
  d.device.backend = Backend::rocm;
  d.device.compute_major = 9;
  CHECK(!cap.supports(d, 1, 1, 1, 1));
  cap.device.backend = Backend::rocm;
  CHECK(cap.supports(d, 1, 1, 1, 1));
}

void s_events_come_from_many_threads() {
  VectorEventSink sink;
  sink.set_capacity(100000);
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t) threads.emplace_back([&] { for (int i = 0; i < 5000; ++i) sink.emit(BatchEvent{}); });
  for (auto& t : threads) t.join();
  CHECK_EQ(sink.events().size(), 20000);
}

// ----- state files -----

void s_a_retried_member_does_not_spoil_the_file() {
  Rig rig(base_policy());
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), remote_cap(5)).ok());
  rig.submit(meta("r", TenantId(1)));
  rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
  NEED(pd.ok() && pd.value().members.size() == 2);
  auto c = completion_for(pd.value(), 5);
  c.members.push_back(outcome(pd.value().members[0], CompletionStatus::retryable_failure));
  CHECK(rig.f().complete(c).ok());
  CHECK_EQ(rig.f().tick().sealed_batches.size(), 1);  // the member is in a second batch now
  NEED(rig.f().persist_to(k_state).ok());
  Rig next(base_policy());
  NEED(next.f().recover_from(k_state).ok());
  CHECK(next.f().register_worker(WorkerId(5), WorkerBootId(1), remote_cap(5)).ok());
  c.members = {outcome(pd.value().members[1], CompletionStatus::success)};
  CHECK(next.f().complete(c).ok());
  CHECK(next.batch(rep.sealed_batches.front()).state == BatchState::completed);
}

void s_a_recovered_batch_completes() {
  Rig rig(base_policy());
  const RequestId gone = rig.submit(meta("r", TenantId(1)));
  rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  CHECK(rig.f().cancel(gone, CancellationReason::client_request).ok());
  NEED(rig.f().persist_to(k_state).ok());
  Rig next(base_policy());
  NEED(next.f().recover_from(k_state).ok());
  CHECK(next.run(rep.sealed_batches.front()));
  CHECK(next.batch(rep.sealed_batches.front()).state == BatchState::completed);
}

void s_a_worker_restarted_during_recovery_returns_its_work() {
  Rig rig(base_policy());
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), remote_cap(5)).ok());
  const RequestId id = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  NEED(rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1)).ok());
  NEED(rig.f().persist_to(k_state).ok());
  Rig next(base_policy());
  NEED(next.f().recover_from(k_state).ok());
  CHECK(next.request(id).state == RequestState::dispatched);
  CHECK(next.f().register_worker(WorkerId(5), WorkerBootId(2), remote_cap(5)).ok());
  CHECK(next.request(id).state == RequestState::eligible);
}

void s_a_clock_that_starts_over_keeps_waits_and_deadlines() {
  Rig rig(holding_policy(), 1000000 * k_ms);
  const RequestId waits = rig.submit(meta("r", TenantId(1)));
  RequestMetadata urgent = meta("q", TenantId(1));
  urgent.deadline.absolute_ns = 1000005 * k_ms;
  const RequestId due = rig.submit(urgent);
  NEED(rig.f().persist_to(k_state).ok());
  Rig next(holding_policy(), 10 * k_ms);  // the machine was started again
  NEED(next.f().recover_from(k_state).ok());
  next.clock->advance(4 * k_ms);
  next.f().expire();
  CHECK(next.request(due).state == RequestState::eligible);
  next.f().tick();
  CHECK(next.request(waits).state == RequestState::batched);
  Rig later(holding_policy(), 10 * k_ms);
  NEED(later.f().recover_from(k_state).ok());
  later.clock->advance(6 * k_ms);
  later.f().expire();
  CHECK(later.request(due).state == RequestState::expired);
}

void s_what_is_saved_can_be_loaded() {
  Rig rig(base_policy());
  RequestMetadata m = meta("r", TenantId(1));
  m.payload.assign(2u << 20, 'x');
  for (int i = 0; i < 1100; ++i) m.descriptor.extensions.push_back("e" + std::to_string(i));
  const RequestId id = rig.submit(m);
  NEED(rig.f().persist_to(k_state).ok());
  Rig next(base_policy());
  CHECK(next.f().recover_from(k_state).ok());
  CHECK(next.request(id).state == RequestState::eligible);
}

void s_an_inconsistent_file_is_refused() {
  const auto accepts = [](const std::function<void(PersistedRuntime&)>& change) {
    PersistedRuntime rt;
    rt.next_request = rt.next_batch = rt.next_attempt = 10;
    PersistedAttempt a;
    a.id = AttemptId(1);
    a.number = 1;
    a.state = RequestState::batched;
    rt.attempts.push_back(a);
    PersistedRequest r;
    r.id = RequestId(1);
    r.descriptor = meta("r", TenantId(1)).descriptor;
    r.state = RequestState::batched;
    r.batch = BatchId(1);
    r.current_attempt = AttemptId(1);
    r.attempt_ids = {AttemptId(1)};
    rt.requests.push_back(r);
    PersistedBatch b;
    b.id = BatchId(1);
    b.state = BatchState::sealed;
    b.members = {RequestId(1)};
    rt.batches.push_back(b);
    change(rt);
    PersistenceStore store;
    return store.save(rt, k_state).ok() && store.load(k_state).ok();
  };
  CHECK(accepts([](PersistedRuntime&) {}));
  CHECK(!accepts([](PersistedRuntime& rt) { rt.batches[0].parents = {BatchId(1)}; }));  // its own parent
  CHECK(!accepts([](PersistedRuntime& rt) { rt.next_request = 1; }));                   // the id would be given out again
  CHECK(!accepts([](PersistedRuntime& rt) { rt.batches[0].members.clear(); }));         // a member of a batch without it
  CHECK(!accepts([](PersistedRuntime& rt) { rt.attempts.clear(); }));
  CHECK(!accepts([](PersistedRuntime& rt) { rt.requests[0].state = RequestState::waiting; }));  // it would be placed twice
  CHECK(!accepts([](PersistedRuntime& rt) { rt.requests[0].descriptor.execution_mode = static_cast<ExecutionMode>(3); }));
}

void s_a_full_disk_keeps_the_state() {
#ifdef __linux__
  Rig rig(base_policy());
  NEED(rig.f().persist_to(k_state).ok());
  rig.submit(meta("r", TenantId(1)));
  const std::string tmp = std::string(k_state) + ".tmp";
  std::remove(tmp.c_str());
  NEED(::symlink("/dev/full", tmp.c_str()) == 0);  // a write to it finds no space
  CHECK(!rig.f().persist_to(k_state).ok());
  std::remove(tmp.c_str());
  Rig next(base_policy());
  CHECK(next.f().recover_from(k_state).ok());
#endif
}

void s_a_state_file_in_use_is_replaced_after_it() {
#ifdef _WIN32
  Rig rig(base_policy());
  NEED(rig.f().persist_to(k_state).ok());
  HANDLE h = CreateFileA(k_state, GENERIC_READ, FILE_SHARE_READ, nullptr, OPEN_EXISTING, 0, nullptr);
  NEED(h != INVALID_HANDLE_VALUE);
  std::thread release([h] { std::this_thread::sleep_for(std::chrono::milliseconds(200)); CloseHandle(h); });
  CHECK(rig.f().persist_to(k_state).ok());
  release.join();
#endif
}

void s_a_damaged_state_is_not_replaced() {
#ifdef BF_TEST_CLI
  const std::string text = "this is not a state file, but it is somebody's";
  { std::ofstream f(k_state, std::ios::binary | std::ios::trunc); f << text; }
  const auto cli = [](const std::string& args) {
    const std::string cmd = "\"" + std::string(BF_TEST_CLI) + "\" " + args + " > _bf_regression_out.txt 2>&1";
#ifdef _WIN32
    return std::system(("\"" + cmd + "\"").c_str());
#else
    return std::system(cmd.c_str());
#endif
  };
  const std::string state = std::string(" --state ") + k_state;
  CHECK(cli("submit --in 10" + state) != 0);
  std::string now;
  { std::ifstream f(k_state, std::ios::binary); now.assign(std::istreambuf_iterator<char>(f), {}); }
  CHECK(now == text);
  std::remove(k_state);
  CHECK(cli("submit --in 10" + state) == 0);
  CHECK(cli("cancel --request 77" + state) != 0);
  CHECK(cli("cancel --request 1x" + state) != 0);
  CHECK(cli("submit --in 10 --phase decoder" + state) != 0);
  CHECK(cli("submit --in 10 --state no/such/folder/x.bfstate") != 0);
  CHECK(cli("no_such_command") != 0);
  std::remove("_bf_regression_out.txt");
#endif
}

// ----- the wire and the coordinator -----

void s_unknown_values_are_malformed() {
  WireSubmit s, s2;
  s.meta = meta("r", TenantId(1));
  CHECK(decode_submit(encode_submit(s), s2));
  s.meta.descriptor.phase = static_cast<Phase>(77);
  CHECK(!decode_submit(encode_submit(s), s2));
  s.meta = meta("r", TenantId(1));
  s.meta.latency = static_cast<LatencyClass>(9);
  CHECK(!decode_submit(encode_submit(s), s2));
  WireComplete c, c2;
  c.completion.members.resize(1);
  c.completion.members[0].status = static_cast<CompletionStatus>(200);
  CHECK(!decode_complete(encode_complete(c), c2));
  c.completion.members[0].status = CompletionStatus::stale;
  CHECK(decode_complete(encode_complete(c), c2));
}

void s_a_port_has_one_server() {
  Server a, b;
  Error e;
  NEED(a.bind(0, e));
  CHECK(!b.bind(a.port(), e));
}

struct Coordinator {
  std::uint16_t port;
  std::atomic<int> exit_code{-1};
  std::thread thread;
  explicit Coordinator(std::uint16_t p) : port(p) {
    thread = std::thread([this] {
      std::string name = "coordinator", number = std::to_string(port);
      char* argv[] = {name.data(), number.data()};
      exit_code = coordinator_main(2, argv);
    });
  }
  std::unique_ptr<Channel> connect() const {
    for (int i = 0; i < 100; ++i) {
      auto c = std::make_unique<Channel>();
      Error e;
      if (c->connect("127.0.0.1", port, e)) return c;
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    give_up("no coordinator");
    return nullptr;
  }
  ~Coordinator() { stop(); }
  void stop() {
    if (!thread.joinable()) return;
    auto c = connect();
    FrameMessage m;
    Error e;
    m.type = MessageType::shutdown;
    c->send(m, e);
    for (int i = 0; i < 250 && exit_code < 0; ++i) std::this_thread::sleep_for(std::chrono::milliseconds(20));
    if (exit_code != 0) give_up("the coordinator does not stop");
    thread.join();
  }
};

FrameMessage ask(Channel& ch, MessageType type, std::vector<std::uint8_t> body = {}) {
  FrameMessage m, answer;
  Error e;
  m.type = type;
  m.body = std::move(body);
  if (!ch.send(m, e) || !ch.recv(answer, e)) give_up("the coordinator does not answer");
  return answer;
}
RequestId submit(Channel& ch) {
  WireSubmit s;
  s.meta = meta("r", TenantId(1));
  WireSubmitResp r;
  if (!decode_submit_resp(ask(ch, MessageType::submit, encode_submit(s)).body, r)) give_up("no answer to a submit");
  return r.request;
}
std::unique_ptr<Channel> join_as_worker(const Coordinator& c, std::uint64_t worker, std::uint64_t boot) {
  auto ch = c.connect();
  WireRegister r;
  r.worker = WorkerId(worker);
  r.boot = WorkerBootId(boot);
  r.cap = remote_cap(worker);
  FrameMessage m;
  Error e;
  m.type = MessageType::register_worker;
  m.body = encode_register(r);
  ch->send(m, e);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  return ch;
}
// The next batch the worker is handed. The watchdog ends a wait without one.
BatchExecution next_batch(Channel& ch) {
  FrameMessage m;
  Error e;
  WireDispatch d;
  while (ch.recv(m, e)) {
    if (m.type == MessageType::dispatch && decode_dispatch(m.body, d)) return d.exec;
  }
  return BatchExecution{};
}

void s_a_batch_waits_for_a_worker() {
  Coordinator c(29871);
  auto client = c.connect();
  const RequestId id = submit(*client);
  auto w = join_as_worker(c, 1, 1);
  const auto got = next_batch(*w);
  NEED(got.members.size() == 1);
  CHECK(got.members[0].request == id);
}

void s_a_lost_worker_returns_its_batch() {
  Coordinator c(29872);
  auto client = c.connect();
  auto first = join_as_worker(c, 1, 1);
  const RequestId id = submit(*client);
  NEED(next_batch(*first).members.size() == 1);
  first.reset();
  auto second = join_as_worker(c, 2, 1);
  const auto got = next_batch(*second);
  NEED(got.members.size() == 1);
  CHECK(got.members[0].request == id);
}

void s_a_worker_that_came_back_is_kept() {
  Coordinator c(29873);
  auto client = c.connect();
  auto before = join_as_worker(c, 1, 1);
  auto now = join_as_worker(c, 1, 2);
  before.reset();
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  const RequestId id = submit(*client);
  const auto got = next_batch(*now);
  NEED(got.members.size() == 1);
  CHECK(got.members[0].request == id);
}

void s_every_message_is_answered() {
  Coordinator c(29874);
  auto client = c.connect();
  CHECK(ask(*client, MessageType::ping).type == MessageType::ack);
}

void s_clients_and_workers_at_once() {
  Coordinator c(29875);
  std::vector<std::thread> workers, clients;
  std::vector<std::unique_ptr<Channel>> channels;
  for (std::uint64_t w = 1; w <= 2; ++w) channels.push_back(join_as_worker(c, w, 1));
  for (std::uint64_t w = 1; w <= 2; ++w) {
    workers.emplace_back([w, ch = channels[w - 1].get()] {
      for (;;) {
        const auto exec = next_batch(*ch);
        if (exec.members.empty()) return;
        WireComplete done;
        done.completion = completion_for(exec, w);
        for (const auto& m : exec.members) done.completion.members.push_back(outcome(m, CompletionStatus::success));
        FrameMessage m;
        Error e;
        m.type = MessageType::complete;
        m.body = encode_complete(done);
        ch->send(m, e);
      }
    });
  }
  for (int t = 0; t < 4; ++t) clients.emplace_back([&] { auto ch = c.connect(); for (int i = 0; i < 100; ++i) submit(*ch); });
  for (auto& t : clients) t.join();
  auto client = c.connect();
  std::uint64_t completed = 0;
  for (int i = 0; i < 250 && completed < 400; ++i) {
    WireStatusResp s;
    if (decode_status_resp(ask(*client, MessageType::status).body, s)) completed = s.stats.requests_completed;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  CHECK_EQ(completed, 400);
  c.stop();  // which ends the workers' connections
  for (auto& t : workers) t.join();
}

struct Scenario {
  const char* name;
  void (*run)();
};
const Scenario k_scenarios[] = {
    {"moved_members_keep_their_outcome", s_moved_members_keep_their_outcome},
    {"merging_keeps_a_tenants_share", s_merging_keeps_a_tenants_share},
    {"a_member_of_a_half_finished_batch_can_be_cancelled", s_a_member_of_a_half_finished_batch_can_be_cancelled},
    {"a_batch_nothing_fits_into_is_sealed", s_a_batch_nothing_fits_into_is_sealed},
    {"every_wait_limit_holds", s_every_wait_limit_holds},
    {"a_late_member_keeps_its_wait", s_a_late_member_keeps_its_wait},
    {"a_retry_does_not_hide_a_batch", s_a_retry_does_not_hide_a_batch},
    {"a_batch_fits_a_worker_in_every_measure", s_a_batch_fits_a_worker_in_every_measure},
    {"a_retry_keeps_the_headroom", s_a_retry_keeps_the_headroom},
    {"reports_are_filled_in", s_reports_are_filled_in},
    {"a_running_batch_blocks_nobody", s_a_running_batch_blocks_nobody},
    {"an_executor_told_to_stop_can_use_the_runtime", s_an_executor_told_to_stop_can_use_the_runtime},
    {"a_run_waits_for_a_cancel_in_its_executor", s_a_run_waits_for_a_cancel_in_its_executor},
    {"an_executor_that_fails_loses_nothing", s_an_executor_that_fails_loses_nothing},
    {"a_lesser_device_does_not_support_a_batch", s_a_lesser_device_does_not_support_a_batch},
    {"events_come_from_many_threads", s_events_come_from_many_threads},
    {"a_retried_member_does_not_spoil_the_file", s_a_retried_member_does_not_spoil_the_file},
    {"a_recovered_batch_completes", s_a_recovered_batch_completes},
    {"a_worker_restarted_during_recovery_returns_its_work", s_a_worker_restarted_during_recovery_returns_its_work},
    {"a_clock_that_starts_over_keeps_waits_and_deadlines", s_a_clock_that_starts_over_keeps_waits_and_deadlines},
    {"what_is_saved_can_be_loaded", s_what_is_saved_can_be_loaded},
    {"an_inconsistent_file_is_refused", s_an_inconsistent_file_is_refused},
    {"a_full_disk_keeps_the_state", s_a_full_disk_keeps_the_state},
    {"a_state_file_in_use_is_replaced_after_it", s_a_state_file_in_use_is_replaced_after_it},
    {"a_damaged_state_is_not_replaced", s_a_damaged_state_is_not_replaced},
    {"unknown_values_are_malformed", s_unknown_values_are_malformed},
    {"a_port_has_one_server", s_a_port_has_one_server},
    {"a_batch_waits_for_a_worker", s_a_batch_waits_for_a_worker},
    {"a_lost_worker_returns_its_batch", s_a_lost_worker_returns_its_batch},
    {"a_worker_that_came_back_is_kept", s_a_worker_that_came_back_is_kept},
    {"every_message_is_answered", s_every_message_is_answered},
    {"clients_and_workers_at_once", s_clients_and_workers_at_once},
};

}  // namespace

int main(int argc, char** argv) {
  const std::string only = argc > 1 ? argv[1] : "";
  // A scenario that waits for something that never comes ends here.
  static std::atomic<int> started{0};
  std::thread([] {
    for (int seen = 0, same = 0;;) {
      std::this_thread::sleep_for(std::chrono::seconds(1));
      const int now = started;
      same = now == seen ? same + 1 : 0;
      seen = now;
      if (same >= 15) give_up("the scenario does not end");
    }
  }).detach();
  int ran = 0;
  for (const Scenario& sc : k_scenarios) {
    if (!only.empty() && only != sc.name) continue;
    ++started;
    const int before = testfw::g_failures.load();
    sc.run();
    std::printf("  %s %s\n", testfw::g_failures.load() == before ? "ok  " : "FAIL", sc.name);
    std::fflush(stdout);
    ++ran;
  }
  std::remove(k_state);
  if (ran == 0) { std::printf("no such scenario: %s\n", only.c_str()); return 2; }
  return testfw::exit_code();
}
