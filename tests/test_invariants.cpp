// Batch Fabric invariants: fairness accounting, formation, split/merge,
// cancellation, completion authority, dispatch and epoch/worker changes. Each
// scenario stands alone; naming one on the command line runs only that one.
#include "batch_fabric/batch_fabric.hpp"
#include "testfw.hpp"
#include <cstdio>
#include <memory>
#include <string>
#include <vector>

using namespace batch_fabric;

// Like REQUIRE, for the scenario functions below: a failed precondition is
// reported and ends the scenario.
#define NEED(cond)                                                              \
  do {                                                                          \
    testfw::g_checks.fetch_add(1);                                              \
    if (!(cond)) {                                                              \
      testfw::report_fail(__FILE__, __LINE__, #cond);                           \
      return;                                                                   \
    }                                                                           \
  } while (0)

namespace {

RequestMetadata meta(const std::string& rev, TenantId tenant, std::uint64_t work = 100) {
  RequestMetadata m;
  m.tenant = tenant;
  m.descriptor.model = ModelIdentity("m");
  m.descriptor.revision = ModelRevision(rev);
  m.descriptor.adapter = AdapterIdentity("base");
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
  p.constraints.budget.max_input_tokens = 100000;
  p.constraints.budget.max_work = 100000;
  p.constraints.global_max_wait_ns = 1000000;
  p.constraints.minimum_preferred_batch = 1;
  p.wait.global_max_wait_ns = 1000000;
  p.retry.max_attempts = 3;
  return p;
}

// Keeps a batch forming until its max wait (1 ms) has elapsed.
BatchPolicy holding_policy() {
  BatchPolicy p = base_policy();
  p.constraints.minimum_preferred_batch = 8;
  return p;
}

struct Rig {
  std::shared_ptr<SimulatedClock> clock = std::make_shared<SimulatedClock>(0);
  std::unique_ptr<BatchFabric> fabric;
  explicit Rig(const BatchPolicy& policy) {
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
    for (const auto& e : fabric->snapshot().requests) {
      if (e.request == id) return e;
    }
    return RequestSnapshotEntry{};
  }
  BatchSnapshotEntry batch(const BatchId& id) {
    for (const auto& e : fabric->snapshot().batches) {
      if (e.batch == id) return e;
    }
    return BatchSnapshotEntry{};
  }
  std::vector<BatchId> batches_in(BatchState s) {
    std::vector<BatchId> out;
    for (const auto& e : fabric->snapshot().batches) {
      if (e.state == s) out.push_back(e.batch);
    }
    return out;
  }
};

ExecutorCapability local_cap() {
  ExecutorCapability c;
  c.worker = WorkerId(0);
  c.backend = Backend::cpu;
  return c;
}

// Records what it is handed; can be told to fail.
class RecordingExecutor final : public IExecutor {
 public:
  explicit RecordingExecutor(const ExecutorCapability& cap, bool fail = false) : cap_(cap), fail_(fail) {}
  std::string name() const override { return "recording"; }
  const ExecutorCapability& capability() const override { return cap_; }
  Result<std::vector<MemberResult>> execute(const BatchExecution& batch) override {
    for (const auto& m : batch.members) seen.push_back(m.request);
    if (fail_) return Result<std::vector<MemberResult>>::err(ErrorCode::internal, "executor down");
    std::vector<MemberResult> out;
    for (const auto& m : batch.members) out.push_back(MemberResult{m.request, m.attempt, "ok"});
    return Result<std::vector<MemberResult>>::ok(std::move(out));
  }
  std::vector<RequestId> seen;

 private:
  ExecutorCapability cap_;
  bool fail_;
};

// A completion for `exec` as worker `worker` (boot 1 unless given) would send it.
BatchCompletion completion_for(const BatchExecution& exec, std::uint64_t worker, std::uint64_t boot = 1) {
  BatchCompletion c;
  c.worker = WorkerId(worker);
  c.boot = WorkerBootId(boot);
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

void s_deferred_request_is_not_lost() {
  BatchPolicy p = base_policy();
  p.fairness.max_outstanding_per_tenant = 150;  // each request is 100 units of work
  Rig rig(p);
  for (int i = 0; i < 3; ++i) rig.submit(meta("r", TenantId(1)));
  CpuExecutor exec(local_cap());
  for (int i = 0; i < 6; ++i) {
    rig.clock->advance(2000000);
    auto rep = rig.f().tick();
    for (const auto& bid : rep.sealed_batches) (void)rig.f().dispatch_and_run(bid, exec);
  }
  const auto st = rig.f().stats();
  CHECK_EQ(st.requests_completed, 3);
  CHECK_EQ(st.waiting_now, 0);
}

void s_empty_batch_is_not_sealed() {
  Rig rig(holding_policy());
  const RequestId r = rig.submit(meta("r", TenantId(1)));
  CHECK(rig.f().tick().sealed_batches.empty());
  CHECK(rig.f().cancel(r, CancellationReason::client_request).ok());
  rig.clock->advance(2000000);
  CHECK(rig.f().tick().sealed_batches.empty());
  CHECK_EQ(rig.f().stats().batches_sealed, 0);
  CHECK(rig.batches_in(BatchState::sealed).empty());
}

void s_seal_reason() {
  BatchPolicy p = base_policy();
  p.constraints.budget.max_requests = 2;
  Rig rig(p);
  rig.submit(meta("r", TenantId(1)));
  rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  CHECK(rig.batch(rep.sealed_batches.front()).seal_reason == SealReason::max_count_reached);
}

void s_split_sealed() {
  Rig rig(base_policy());
  std::vector<RequestId> ids;
  for (int i = 0; i < 6; ++i) ids.push_back(rig.submit(meta("r", TenantId(1))));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  auto sp = rig.f().split(rep.sealed_batches.front(), SplitReason::policy);
  NEED(sp.ok());
  // Every member belongs to one of the two sealed halves, not to the batch
  // they superseded.
  for (const auto& id : ids) CHECK(rig.batch(rig.request(id).batch).state == BatchState::sealed);
  CHECK(rig.f().cancel(ids.front(), CancellationReason::client_request).ok());
  CpuExecutor exec(local_cap());
  for (const auto& bid : rig.batches_in(BatchState::sealed)) CHECK(rig.f().dispatch_and_run(bid, exec).ok());
  const auto st = rig.f().stats();
  CHECK_EQ(st.requests_completed, 5);
  CHECK_EQ(st.cancelled, 1);
}

void s_split_forming() {
  Rig rig(holding_policy());
  for (int i = 0; i < 4; ++i) rig.submit(meta("r", TenantId(1)));
  CHECK(rig.f().tick().sealed_batches.empty());
  auto forming = rig.batches_in(BatchState::forming);
  NEED(forming.size() == 1);
  NEED(rig.f().split(forming.front(), SplitReason::policy).ok());
  rig.clock->advance(2000000);
  auto rep = rig.f().tick();
  // Both halves seal (the same tick may then merge them back into one batch).
  CHECK(!rep.sealed_batches.empty());
  CpuExecutor exec(local_cap());
  for (const auto& bid : rep.sealed_batches) CHECK(rig.f().dispatch_and_run(bid, exec).ok());
  CHECK_EQ(rig.f().stats().requests_completed, 4);
  CHECK_EQ(rig.f().count_in_state(RequestState::reserved), 0);
}

void s_auto_split_recursion() {
  Rig rig(base_policy());
  ExecutorCapability small;
  small.worker = WorkerId(7);
  small.max_batch_size = 2;
  NEED(rig.f().register_worker(WorkerId(7), WorkerBootId(1), small).ok());
  for (int i = 0; i < 8; ++i) rig.submit(meta("r", TenantId(1)));
  for (int i = 0; i < 3; ++i) (void)rig.f().tick();
  std::size_t members = 0;
  for (const auto& bid : rig.batches_in(BatchState::sealed)) {
    const auto e = rig.batch(bid);
    CHECK(e.member_count <= 2);
    members += e.member_count;
  }
  CHECK_EQ(members, 8);
}

void s_self_merge() {
  Rig rig(base_policy());
  rig.submit(meta("r", TenantId(1)));
  rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  const BatchId b = rep.sealed_batches.front();
  CHECK(!rig.f().merge(b, b, MergeReason::policy).ok());
  CHECK_EQ(rig.batch(b).member_count, 2);
  CHECK(rig.batch(b).state == BatchState::sealed);
}

void s_merge_rules() {
  // The merge cap is per tick, not for the lifetime of the runtime.
  BatchPolicy p = base_policy();
  p.merge.max_merges_per_cycle = 1;
  Rig rig(p);
  for (int i = 0; i < 3; ++i) {
    rig.submit(meta("r", TenantId(1)));
    (void)rig.f().tick();
  }
  CHECK_EQ(rig.f().stats().batches_merged, 2);

  // Batches from different epochs do not merge.
  Rig two(base_policy());
  two.submit(meta("r", TenantId(1)));
  (void)two.f().tick();
  two.f().roll_epoch();
  two.submit(meta("r", TenantId(1)));
  (void)two.f().tick();
  CHECK_EQ(two.f().stats().batches_merged, 0);
  CHECK_EQ(two.batches_in(BatchState::sealed).size(), 2);
}

void s_cancel_after_seal_not_executed() {
  Rig rig(base_policy());
  const RequestId r1 = rig.submit(meta("r", TenantId(1)));
  const RequestId r2 = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  CHECK(rig.f().cancel(r1, CancellationReason::client_request).ok());
  RecordingExecutor exec(local_cap());
  CHECK(rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
  CHECK_EQ(exec.seen.size(), 1);
  CHECK(!exec.seen.empty() && exec.seen.front() == r2);
  CHECK(rig.request(r1).state == RequestState::cancelled);
  CHECK(rig.request(r2).state == RequestState::completed);
  CHECK(rig.batch(rep.sealed_batches.front()).state == BatchState::completed);

  // A batch whose every member was cancelled runs nothing at all.
  Rig all(base_policy());
  const RequestId only = all.submit(meta("r", TenantId(1)));
  auto rep2 = all.f().tick();
  NEED(rep2.sealed_batches.size() == 1);
  CHECK(all.f().cancel(only, CancellationReason::client_request).ok());
  RecordingExecutor exec2(local_cap());
  CHECK(all.f().dispatch_and_run(rep2.sealed_batches.front(), exec2).ok());
  CHECK(exec2.seen.empty());
  CHECK(all.batch(rep2.sealed_batches.front()).state == BatchState::completed);
}

void s_executor_failure() {
  Rig rig(base_policy());
  const RequestId r1 = rig.submit(meta("r", TenantId(1)));
  const RequestId r2 = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  CHECK(rig.f().cancel(r1, CancellationReason::client_request).ok());
  RecordingExecutor exec(local_cap(), /*fail=*/true);
  CHECK(!rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
  CHECK(rig.request(r1).state == RequestState::cancelled);  // cancelled work is not revived
  CHECK(rig.request(r2).state == RequestState::eligible);   // the failed member gets a new attempt
  CHECK_EQ(rig.request(r2).attempt_number, 2);
  CHECK(rig.batch(rep.sealed_batches.front()).state == BatchState::failed);
}

void s_retry_rules() {
  Rig rig(base_policy());
  NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), ExecutorCapability{}).ok());
  const RequestId done = rig.submit(meta("r", TenantId(1)));
  auto rep = rig.f().tick();
  NEED(rep.sealed_batches.size() == 1);
  CpuExecutor exec(local_cap());
  NEED(rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
  CHECK(!rig.f().retry(done).ok());  // completed work is not run again
  CHECK(rig.request(done).state == RequestState::completed);

  const RequestId gone = rig.submit(meta("r", TenantId(1)));
  CHECK(rig.f().cancel(gone, CancellationReason::client_request).ok());
  CHECK(!rig.f().retry(gone).ok());  // nor is cancelled work
  CHECK(rig.request(gone).state == RequestState::cancelled);

  const RequestId waiting = rig.submit(meta("r", TenantId(1)));
  CHECK(!rig.f().retry(waiting).ok());  // it already has a live attempt
  CHECK_EQ(rig.request(waiting).attempt_number, 1);

  // A failed request is what retry() is for.
  auto rep2 = rig.f().tick();
  NEED(rep2.sealed_batches.size() == 1);
  auto pd = rig.f().prepare_dispatch(rep2.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
  NEED(pd.ok());
  BatchCompletion c = completion_for(pd.value(), 5);
  c.members.push_back(outcome(pd.value().members.front(), CompletionStatus::non_retryable_failure));
  NEED(rig.f().complete(c).ok());
  CHECK(rig.request(waiting).state == RequestState::failed);
  CHECK(rig.f().retry(waiting).ok());
  CHECK_EQ(rig.request(waiting).attempt_number, 2);
}

void s_completion_authority() {
  // (a) only the worker a batch went to can report on it; (b) members may be
  // reported over several completions.
  {
    Rig rig(base_policy());
    NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), ExecutorCapability{}).ok());
    NEED(rig.f().register_worker(WorkerId(6), WorkerBootId(1), ExecutorCapability{}).ok());
    rig.submit(meta("r", TenantId(1)));
    rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
    NEED(pd.ok());
    const BatchExecution exec = pd.value();
    NEED(exec.members.size() == 2);

    BatchCompletion foreign = completion_for(exec, 6);
    for (const auto& m : exec.members) foreign.members.push_back(outcome(m, CompletionStatus::success));
    auto fr = rig.f().complete(foreign);
    CHECK(!fr.ok() && fr.error().code() == ErrorCode::stale_worker);
    CHECK_EQ(rig.f().stats().requests_completed, 0);

    BatchCompletion part1 = completion_for(exec, 5);
    part1.members.push_back(outcome(exec.members[0], CompletionStatus::success));
    CHECK(rig.f().complete(part1).ok());
    CHECK(rig.batch(exec.batch).state == BatchState::partially_completed);
    BatchCompletion part2 = completion_for(exec, 5);
    part2.members.push_back(outcome(exec.members[1], CompletionStatus::success));
    CHECK(rig.f().complete(part2).ok());
    CHECK(rig.batch(exec.batch).state == BatchState::completed);
    CHECK_EQ(rig.f().stats().requests_completed, 2);
  }
  // (c) a report speaks only for the members of its own batch.
  {
    Rig rig(base_policy());
    NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), ExecutorCapability{}).ok());
    rig.submit(meta("x", TenantId(1)));
    const RequestId y = rig.submit(meta("y", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 2);
    auto p0 = rig.f().prepare_dispatch(rep.sealed_batches[0], WorkerId(5), WorkerBootId(1));
    auto p1 = rig.f().prepare_dispatch(rep.sealed_batches[1], WorkerId(5), WorkerBootId(1));
    NEED(p0.ok() && p1.ok());
    const BatchExecution& of_x = p0.value().members.front().request == y ? p1.value() : p0.value();
    const BatchExecution& of_y = p0.value().members.front().request == y ? p0.value() : p1.value();
    BatchCompletion c = completion_for(of_x, 5);
    c.members.push_back(outcome(of_y.members.front(), CompletionStatus::success));
    (void)rig.f().complete(c);
    CHECK(rig.request(y).state == RequestState::dispatched);
  }
  // (d) a retried member does not hold its old batch open; (e) a member the
  // worker did not run goes back for another attempt.
  {
    Rig rig(base_policy());
    NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), ExecutorCapability{}).ok());
    rig.submit(meta("r", TenantId(1)));
    rig.submit(meta("r", TenantId(1)));
    rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
    NEED(pd.ok());
    const BatchExecution exec = pd.value();
    NEED(exec.members.size() == 3);
    BatchCompletion c = completion_for(exec, 5);
    c.members.push_back(outcome(exec.members[0], CompletionStatus::success));
    c.members.push_back(outcome(exec.members[1], CompletionStatus::retryable_failure));
    c.members.push_back(outcome(exec.members[2], CompletionStatus::deferred));
    CHECK(rig.f().complete(c).ok());
    CHECK(rig.batch(exec.batch).state == BatchState::completed);
    CHECK(rig.request(exec.members[1].request).state == RequestState::eligible);
    CHECK_EQ(rig.request(exec.members[1].request).attempt_number, 2);
    CHECK(rig.request(exec.members[2].request).state == RequestState::eligible);
    CHECK_EQ(rig.request(exec.members[2].request).attempt_number, 2);
  }
}

void s_dispatch_checks() {
  // A batch is not handed to an executor it does not fit.
  {
    Rig rig(base_policy());
    for (int i = 0; i < 4; ++i) rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    ExecutorCapability small = local_cap();
    small.max_batch_size = 2;
    RecordingExecutor exec(small);
    auto dr = rig.f().dispatch_and_run(rep.sealed_batches.front(), exec);
    CHECK(!dr.ok() && dr.error().code() == ErrorCode::batch_too_large);
    CHECK(exec.seen.empty());
    CHECK(rig.batch(rep.sealed_batches.front()).state == BatchState::sealed);
  }
  // Nor is it run for a worker that is not registered and could never report.
  {
    Rig rig(base_policy());
    const RequestId r = rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    ExecutorCapability unknown = local_cap();
    unknown.worker = WorkerId(99);
    RecordingExecutor exec(unknown);
    CHECK(!rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
    CHECK(exec.seen.empty());
    CHECK(rig.request(r).state == RequestState::batched);
  }
  // A batch sealed before an epoch roll runs under the epoch it is dispatched in.
  {
    Rig rig(base_policy());
    rig.submit(meta("r", TenantId(1)));
    rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    rig.f().roll_epoch();
    CpuExecutor exec(local_cap());
    CHECK(rig.f().dispatch_and_run(rep.sealed_batches.front(), exec).ok());
    CHECK_EQ(rig.f().stats().requests_completed, 2);
    CHECK_EQ(rig.f().stats().running_now, 0);
  }
  // A member whose deadline passed while it sat sealed is expired, not run.
  {
    Rig rig(base_policy());
    RequestMetadata m = meta("r", TenantId(1));
    m.deadline.absolute_ns = 500000;
    const RequestId r = rig.submit(m);
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    rig.clock->advance(1000000);
    RecordingExecutor exec(local_cap());
    (void)rig.f().dispatch_and_run(rep.sealed_batches.front(), exec);
    CHECK(exec.seen.empty());
    CHECK(rig.request(r).state == RequestState::expired);
  }
}

void s_epoch_roll_recovers() {
  // Work in flight when the epoch rolls can never be completed under the old
  // epoch; it is given a new attempt instead of being left dispatched.
  {
    Rig rig(base_policy());
    NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), ExecutorCapability{}).ok());
    const RequestId r1 = rig.submit(meta("r", TenantId(1)));
    const RequestId r2 = rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
    NEED(pd.ok());
    const BatchExecution old_exec = pd.value();
    rig.f().roll_epoch();
    CHECK(rig.request(r1).state == RequestState::eligible);
    CHECK(rig.request(r2).state == RequestState::eligible);
    CHECK_EQ(rig.request(r1).attempt_number, 2);
    BatchCompletion late = completion_for(old_exec, 5);
    for (const auto& m : old_exec.members) late.members.push_back(outcome(m, CompletionStatus::success));
    auto lr = rig.f().complete(late);
    CHECK(!lr.ok() && lr.error().code() == ErrorCode::stale_epoch);
    auto rep2 = rig.f().tick();
    NEED(rep2.sealed_batches.size() == 1);
    auto pd2 = rig.f().prepare_dispatch(rep2.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
    NEED(pd2.ok());
    BatchCompletion fresh = completion_for(pd2.value(), 5);
    for (const auto& m : pd2.value().members) fresh.members.push_back(outcome(m, CompletionStatus::success));
    CHECK(rig.f().complete(fresh).ok());
    CHECK_EQ(rig.f().stats().requests_completed, 2);
    CHECK_EQ(rig.f().stats().running_now, 0);
  }
  // The same holds for a worker that comes back with a new boot identity.
  {
    Rig rig(base_policy());
    NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(1), ExecutorCapability{}).ok());
    const RequestId r = rig.submit(meta("r", TenantId(1)));
    auto rep = rig.f().tick();
    NEED(rep.sealed_batches.size() == 1);
    auto pd = rig.f().prepare_dispatch(rep.sealed_batches.front(), WorkerId(5), WorkerBootId(1));
    NEED(pd.ok());
    NEED(rig.f().register_worker(WorkerId(5), WorkerBootId(2), ExecutorCapability{}).ok());
    CHECK(rig.request(r).state == RequestState::eligible);
    BatchCompletion late = completion_for(pd.value(), 5, 1);
    late.members.push_back(outcome(pd.value().members.front(), CompletionStatus::success));
    auto lr = rig.f().complete(late);
    CHECK(!lr.ok() && lr.error().code() == ErrorCode::stale_worker);
    CHECK_EQ(rig.f().stats().requests_completed, 0);
  }
}

void s_compatibility() {
  ModelDescriptor a = meta("r", TenantId(1)).descriptor;
  ModelDescriptor b = a;
  a.tokenizer = TokenizerIdentity("tok-a");
  b.tokenizer = TokenizerIdentity("tok-b");
  CHECK(CompatibilityKey::build(a) != CompatibilityKey::build(b));
  CHECK(evaluate_compatibility(a, b) != CompatibilityDecision::compatible);

  Digest zero{};
  CHECK(CompatibilityKey(zero).is_null());
  Digest sparse{};
  sparse[1] = 7;  // bytes 0 and 2 are zero, the key is not
  CHECK(!CompatibilityKey(sparse).is_null());
}

void s_forming_expiry() {
  Rig rig(holding_policy());
  RequestMetadata m = meta("r", TenantId(1));
  m.deadline.absolute_ns = 500000;
  const RequestId r = rig.submit(m);
  CHECK(rig.f().tick().sealed_batches.empty());
  CHECK(rig.request(r).state == RequestState::reserved);
  rig.clock->advance(600000);
  rig.f().expire();
  CHECK(rig.request(r).state == RequestState::expired);
  const auto st = rig.f().stats();
  CHECK_EQ(st.expired, 1);
  CHECK_EQ(st.cancelled, 0);
}

struct Scenario { const char* name; void (*run)(); };
const Scenario k_scenarios[] = {
    {"deferred_request_is_not_lost", s_deferred_request_is_not_lost},
    {"empty_batch_is_not_sealed", s_empty_batch_is_not_sealed},
    {"seal_reason", s_seal_reason},
    {"split_sealed", s_split_sealed},
    {"split_forming", s_split_forming},
    {"auto_split_recursion", s_auto_split_recursion},
    {"self_merge", s_self_merge},
    {"merge_rules", s_merge_rules},
    {"cancel_after_seal_not_executed", s_cancel_after_seal_not_executed},
    {"executor_failure", s_executor_failure},
    {"retry_rules", s_retry_rules},
    {"completion_authority", s_completion_authority},
    {"dispatch_checks", s_dispatch_checks},
    {"epoch_roll_recovers", s_epoch_roll_recovers},
    {"compatibility", s_compatibility},
    {"forming_expiry", s_forming_expiry},
};

}  // namespace

int main(int argc, char** argv) {
  const std::string only = argc > 1 ? argv[1] : "";
  int ran = 0;
  for (const Scenario& sc : k_scenarios) {
    if (!only.empty() && only != sc.name) continue;
    const int before = testfw::g_failures.load();
    sc.run();
    std::printf("  %s %s\n", testfw::g_failures.load() == before ? "ok  " : "FAIL", sc.name);
    ++ran;
  }
  if (ran == 0) { std::printf("no such scenario: %s\n", only.c_str()); return 2; }
  return testfw::exit_code();
}
