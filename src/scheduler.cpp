#include "batch_fabric/scheduler.hpp"
#include "batch_fabric/persistence.hpp"
#include <algorithm>
#include <condition_variable>
#include <exception>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <vector>

namespace batch_fabric {

namespace {

TimePoint resolve_now(const std::shared_ptr<Clock>& clock, TimePoint now) {
  return now < 0 ? clock->now() : now;
}

bool is_waiting_state(RequestState s) {
  return s == RequestState::eligible || s == RequestState::waiting;
}

}  // namespace

class BatchFabric::Impl {
 public:
  struct AttemptRec {
    AttemptId id;
    std::uint32_t number = 0;
    RequestState state = RequestState::created;
    BatchId batch;
    CompletionStatus outcome = CompletionStatus::success;
    std::string result;
    ErrorCode error = ErrorCode::ok;
    TimePoint started = 0;
    TimePoint completed = 0;
  };

  struct RequestRec {
    RequestId id;
    RequestMetadata meta;
    RequestState state = RequestState::created;
    AttemptId current_attempt;
    std::vector<AttemptId> attempts;
    BatchId batch;
    TimePoint submitted = 0;
    TimePoint sealed_ns = 0;
    CompatibilityKey key;
    bool in_waiting = false;
    bool authoritative_complete = false;
    bool placed = false;  // its work is counted in its tenant's outstanding total
  };

  struct WorkerRec {
    ExecutorCapability cap;
    WorkerBootId boot;
    bool live = false;
    std::uint64_t completed = 0;
  };

  struct BatchRec {
    BatchId id;
    Generation generation;
    BatchEpoch epoch;
    BatchState state = BatchState::forming;
    CompatibilityKey key;
    Phase phase = Phase::prefill;
    ModelDescriptor descriptor;
    std::vector<RequestId> members;
    BatchAccum accum;
    TimePoint formed_ns = 0;
    TimePoint sealed_ns = 0;
    TimePoint dispatched_ns = 0;
    TimePoint completed_ns = 0;
    SealReason seal_reason = SealReason::max_wait_elapsed;
    WorkerId worker;
    WorkerBootId boot;
    bool local = true;
    std::vector<BatchId> parents;
    std::vector<BatchId> children;
    TimePoint allowed_wait_ns = kNoDeadline;
    std::map<RequestId, CompletionStatus> outcomes;
    std::map<RequestId, std::string> member_results;
    std::vector<RequestId> cancelled_before_seal;
  };

  Impl(const BatchFabricConfig& cfg)
      : cfg_(cfg),
        clock_(cfg.clock ? cfg.clock : std::make_shared<RealMonotonicClock>()),
        events_(cfg.events ? cfg.events : std::make_shared<NullEventSink>()),
        fairness_(cfg.policy.fairness),
        former_(cfg.policy, clock_),
        epoch_(BatchEpoch(1)),
        rng_(cfg.seed) {
    policy_ = cfg.policy;
    ExecutorCapability local;
    local.worker = WorkerId(0);
    local.backend = Backend::cpu;
    workers_[WorkerId(0)] = WorkerRec{local, WorkerBootId(0), true, 0};
  }

  BatchFabricConfig cfg_;
  BatchPolicy policy_;
  std::shared_ptr<Clock> clock_;
  std::shared_ptr<EventSink> events_;
  FairnessController fairness_;
  BatchFormer former_;
  BatchEpoch epoch_;
  std::mt19937_64 rng_;
  std::uint64_t next_request_ = 1;
  std::uint64_t next_batch_ = 1;
  std::uint64_t next_attempt_ = 1;
  std::uint64_t next_generation_ = 1;

  std::map<RequestId, RequestRec> requests_;
  std::map<AttemptId, AttemptRec> attempts_;
  std::map<BatchId, BatchRec> batches_;
  std::map<WorkerId, WorkerRec> workers_;
  CompatibilityIndex waiting_index_;
  std::map<CompatibilityKey, BatchId> forming_by_key_;
  std::vector<BatchId> sealed_order_;
  BatchStats stats_;
  bool recovered_ = false;
  std::map<BatchId, IExecutor*> local_runs_;  // executing in this process right now
  std::multiset<BatchId> cancelling_;         // their executors are being told to stop right now
  std::condition_variable cancel_done_;
  FormationReport* report_ = nullptr;         // the tick in progress, told of splits and merges
  std::size_t sweep_at_ = 0;                  // number of requests at which finished ones are retired
  mutable std::mutex mu_;

  BatchId nb() { return BatchId(next_batch_++); }
  RequestId nr() { return RequestId(next_request_++); }
  AttemptId na_() { return AttemptId(next_attempt_++); }
  Generation ng() { return Generation(next_generation_++); }

  RequestRec* find_request(const RequestId& id) {
    auto it = requests_.find(id);
    return it == requests_.end() ? nullptr : &it->second;
  }
  BatchRec* find_batch(const BatchId& id) {
    auto it = batches_.find(id);
    return it == batches_.end() ? nullptr : &it->second;
  }
  AttemptRec* find_attempt(const AttemptId& id) {
    auto it = attempts_.find(id);
    return it == attempts_.end() ? nullptr : &it->second;
  }

  void emit(std::vector<BatchEvent>& ev, EventType type, const RequestId& req,
            const BatchId& bat, const AttemptId& att, const TenantId& tenant,
            const std::string& detail) {
    BatchEvent e;
    e.epoch = epoch_;
    e.time = clock_->now();
    e.type = type;
    e.request = req;
    e.batch = bat;
    e.attempt = att;
    e.tenant = tenant;
    e.detail = detail;
    ev.push_back(std::move(e));
  }

  // Forming batches that are not the current forming batch of their key (the
  // second half of a split). They take no new members, but tick() still seals
  // and expires them like any other forming batch.
  std::set<BatchId> forming_extra_;

  // A request's work counts against its tenant's outstanding cap from the
  // moment it is placed in a batch until it leaves that batch, however it does.
  void release_placed(RequestRec& r) {
    if (!r.placed) return;
    r.placed = false;
    fairness_.note_completed(r.meta.tenant, r.meta.work.value);
  }

  // A forming batch that holds nothing is never sealed: there is nothing to
  // run. One that never held anything leaves no record behind.
  void drop_forming(const BatchId& bid, bool erase_record) {
    auto* b = find_batch(bid);
    if (!b) return;
    auto it = forming_by_key_.find(b->key);
    if (it != forming_by_key_.end() && it->second == bid) forming_by_key_.erase(it);
    forming_extra_.erase(bid);
    if (stats_.forming_now > 0) stats_.forming_now--;
    if (erase_record) batches_.erase(bid); else b->state = BatchState::cancelled;
  }

  // Gives a request a fresh attempt and puts it back in the waiting set, or
  // leaves it failed when no attempt is left or its deadline rules a retry out.
  // Returns true when it was re-queued.
  bool requeue_with_new_attempt(RequestRec& r, AttemptRec& a, const BatchId& from, TimePoint now,
                                std::vector<BatchEvent>& ev, const std::string& why) {
    release_placed(r);
    const bool deadline_ok = !r.meta.deadline.has_deadline() ||
                             r.meta.deadline.remaining(now) > policy_.retry.retry_deadline_gap_ns;
    if (!policy_.retry.enabled || a.number >= policy_.retry.max_attempts || !deadline_ok) {
      r.state = RequestState::failed;
      a.state = RequestState::failed;
      emit(ev, EventType::complete, r.id, from, a.id, r.meta.tenant, why + " (exhausted)");
      return false;
    }
    const std::uint32_t next_number = a.number + 1;
    AttemptId na = na_();
    AttemptRec& fresh = attempts_[na];
    fresh.id = na;
    fresh.number = next_number;
    fresh.state = RequestState::eligible;
    r.current_attempt = na;
    r.attempts.push_back(na);
    r.state = RequestState::eligible;
    r.batch = BatchId();
    r.in_waiting = true;
    waiting_index_.add(r.key, r.id);
    stats_.requests_retried++;
    emit(ev, EventType::retry, r.id, from, na, r.meta.tenant, why);
    return true;
  }

  // A batch handed to a worker under an authority that no longer holds (an
  // older epoch, or a worker boot that has been replaced) can never be
  // completed: every report for it is stale. Its unfinished members get a new
  // attempt and the batch is closed.
  void revoke_batch(BatchRec& b, TimePoint now, std::vector<BatchEvent>& ev, const std::string& why) {
    for (auto m : b.members) {
      if (b.outcomes.count(m) != 0) continue;
      auto* r = find_request(m);
      if (!r || r->batch != b.id || is_request_terminal(r->state)) continue;
      auto* a = find_attempt(r->current_attempt);
      if (!a) continue;
      a->state = RequestState::failed;
      a->outcome = CompletionStatus::stale;
      a->completed = now;
      b.outcomes[m] = CompletionStatus::stale;
      requeue_with_new_attempt(*r, *a, b.id, now, ev, why);
    }
    b.state = BatchState::superseded;
    b.completed_ns = now;
  }

  static bool is_in_flight(BatchState s) {
    return s == BatchState::dispatched || s == BatchState::running ||
           s == BatchState::partially_completed;
  }

  std::uint32_t active_batches(const WorkerId& worker, const WorkerBootId& boot) const {
    std::uint32_t n = 0;
    for (const auto& kv : batches_) {
      if (is_in_flight(kv.second.state) && kv.second.worker == worker && kv.second.boot == boot) ++n;
    }
    return n;
  }

  // Finished requests and batches stay available for inspection, about the
  // newest max_finished_records of each. A coordinator that never forgot one
  // would grow until it ran out of memory.
  void retire_finished() {
    const std::size_t keep = cfg_.max_finished_records;
    if (keep == 0 || requests_.size() < std::max(sweep_at_, keep)) return;
    std::size_t requests = 0, batches = 0;
    for (const auto& kv : requests_) requests += is_request_terminal(kv.second.state) ? 1 : 0;
    for (const auto& kv : batches_) batches += is_batch_terminal(kv.second.state) ? 1 : 0;
    for (auto it = requests_.begin(); requests > keep && it != requests_.end();) {
      if (!is_request_terminal(it->second.state)) { ++it; continue; }
      for (const auto& a : it->second.attempts) attempts_.erase(a);
      it = requests_.erase(it);
      --requests;
    }
    for (auto it = batches_.begin(); batches > keep && it != batches_.end();) {
      if (!is_batch_terminal(it->second.state)) { ++it; continue; }
      it = batches_.erase(it);
      --batches;
    }
    sweep_at_ = requests_.size() + keep / 4 + 1;
  }

  void do_roll_epoch(TimePoint now, std::vector<BatchEvent>& ev) {
    epoch_ = BatchEpoch(epoch_.value + 1);
    for (auto& kv : batches_) {
      if (is_in_flight(kv.second.state)) revoke_batch(kv.second, now, ev, "epoch rolled");
    }
    emit(ev, EventType::epoch_roll, RequestId(), BatchId(), AttemptId(), TenantId(), "epoch roll");
  }

  void do_register_worker(const WorkerId& worker, const WorkerBootId& boot,
                          const ExecutorCapability& cap, TimePoint now, std::vector<BatchEvent>& ev) {
    // What any other boot of this worker was running is gone. That is read from
    // the batches: after a recovery the earlier boot is known only from them.
    for (auto& kv : batches_) {
      BatchRec& b = kv.second;
      if (is_in_flight(b.state) && b.worker == worker && b.boot != boot)
        revoke_batch(b, now, ev, "worker restarted");
    }
    auto& w = workers_[worker];
    w.cap = cap;
    w.boot = boot;
    w.live = true;
    emit(ev, EventType::worker_up, RequestId(), BatchId(), AttemptId(), TenantId(), "worker up");
  }

  // The worker is gone: it is offered nothing more, and what it was running
  // goes back for another attempt.
  bool do_worker_down(const WorkerId& worker, const WorkerBootId& boot, TimePoint now,
                      std::vector<BatchEvent>& ev) {
    bool known = false;
    auto w = workers_.find(worker);
    if (w != workers_.end() && w->second.boot == boot) {
      known = w->second.live;
      w->second.live = false;
    }
    for (auto& kv : batches_) {
      BatchRec& b = kv.second;
      if (!is_in_flight(b.state) || b.worker != worker || b.boot != boot) continue;
      revoke_batch(b, now, ev, "worker down");
      known = true;
    }
    if (known) emit(ev, EventType::worker_down, RequestId(), BatchId(), AttemptId(), TenantId(), "worker down");
    return known;
  }

  // Whether a worker with this capability can take the batch as it stands.
  static bool capability_allows(const ExecutorCapability& cap, const BatchRec& b) {
    return capability_allows(cap, b.descriptor, b.accum);
  }
  static bool capability_allows(const ExecutorCapability& cap, const ModelDescriptor& desc, const BatchAccum& load) {
    std::uint64_t tokens = load.input_tokens + load.output_tokens;
    if (tokens < load.input_tokens) tokens = UINT64_MAX;
    return cap.supports(desc, load.count, tokens, load.work, load.memory);
  }

  // Whether this load is more than any live worker of its kind can take. With
  // no such worker connected nothing is known, and it is not. The entry this
  // process starts with is no worker anybody registered and does not count.
  bool too_large_for_workers(const ModelDescriptor& desc, const BatchAccum& load) const {
    bool any = false;
    for (const auto& kv : workers_) {
      if (!kv.second.live || (kv.first.is_null() && kv.second.boot.is_null())) continue;
      if (!kv.second.cap.supports(desc, 1, 0, 0, 0)) continue;
      if (capability_allows(kv.second.cap, desc, load)) return false;
      any = true;
    }
    return any;
  }

  // Marks a sealed batch as handed to a worker. The authority it runs under is
  // the epoch at this moment, not the epoch it happened to be formed in.
  void mark_dispatched(BatchRec& b, const WorkerId& worker, const WorkerBootId& boot, TimePoint now,
                       std::vector<BatchEvent>& ev) {
    b.state = BatchState::dispatched;
    b.dispatched_ns = now;
    b.worker = worker;
    b.boot = boot;
    b.epoch = epoch_;
    sealed_order_.erase(std::remove(sealed_order_.begin(), sealed_order_.end(), b.id), sealed_order_.end());
    stats_.batches_dispatched++;
    emit(ev, EventType::dispatch, RequestId(), b.id, AttemptId(), TenantId(), "dispatch");
  }

  // The members a worker is actually handed: every member still owed an
  // outcome. One cancelled after the seal is not executed, and one whose
  // deadline has passed is expired here instead of being dispatched.
  void fill_execution(BatchRec& b, BatchExecution& exec, TimePoint now, std::vector<BatchEvent>& ev) {
    exec.batch = b.id;
    exec.generation = b.generation;
    exec.epoch = b.epoch;
    exec.worker = b.worker;
    exec.descriptor = b.descriptor;
    for (auto m : b.members) {
      auto* r = find_request(m);
      if (!r || r->batch != b.id || is_request_terminal(r->state)) continue;
      if (r->meta.deadline.expired(now)) {
        b.outcomes[m] = CompletionStatus::expired;
        complete_request_terminal(m, CompletionStatus::expired, RequestState::expired, now, ev);
        continue;
      }
      r->state = RequestState::dispatched;
      MemberWork mw;
      mw.request = m;
      mw.attempt = r->current_attempt;
      mw.work = r->meta.work.value;
      mw.input_tokens = r->meta.tokens.input;
      mw.output_tokens = r->meta.tokens.output;
      mw.payload = r->meta.payload;
      exec.members.push_back(std::move(mw));
    }
  }

  // A batch is finished once every member has an outcome recorded for it. A
  // member that was retried has its outcome here and its new attempt elsewhere.
  bool all_members_reported(const BatchRec& b) const {
    for (auto m : b.members) {
      if (b.outcomes.find(m) == b.outcomes.end()) return false;
    }
    return true;
  }

  // ---- submit ----
  Result<SubmitOutcome> do_submit(const RequestMetadata& meta, TimePoint now,
                                  std::vector<BatchEvent>& ev) {
    retire_finished();
    SubmitOutcome out;
    if (meta.descriptor.model.value.empty() || meta.descriptor.revision.value.empty()) {
      out.admission = AdmissionDecision::rejected;
      out.reason = "missing model/revision identity";
      stats_.rejected++;
      return Result<SubmitOutcome>::ok(std::move(out));
    }
    RequestId rid = nr();
    AttemptId aid = na_();
    RequestRec& r = requests_[rid];
    r.id = rid;
    r.meta = meta;
    r.submitted = now;
    r.key = CompatibilityKey::build(meta.descriptor);
    r.current_attempt = aid;
    r.attempts.push_back(aid);
    AttemptRec& a = attempts_[aid];
    a.id = aid;
    a.number = 1;
    a.state = RequestState::eligible;

    if (meta.deadline.has_deadline() && meta.deadline.expired(now)) {
      r.state = RequestState::expired;
      a.state = RequestState::expired;
      a.outcome = CompletionStatus::expired;
      stats_.submitted++;
      stats_.expired++;
      out.request = rid; out.attempt = aid; out.admission = AdmissionDecision::expired;
      out.reason = "deadline already expired";
      emit(ev, EventType::submit, rid, BatchId(), aid, meta.tenant, "expired");
      return Result<SubmitOutcome>::ok(std::move(out));
    }

    const auto& budget = policy_.constraints.budget;
    bool oversized = (budget.max_input_tokens != 0 && meta.tokens.input > budget.max_input_tokens) ||
        (budget.max_output_tokens != 0 && meta.tokens.output > budget.max_output_tokens) ||
        (budget.max_work != 0 && meta.work.value > budget.max_work) ||
        (budget.max_memory_bytes != 0 && meta.memory_bytes > budget.max_memory_bytes);
    if (oversized) {
      r.state = RequestState::rejected;
      a.state = RequestState::rejected;
      a.outcome = CompletionStatus::non_retryable_failure;
      stats_.submitted++;
      stats_.rejected++;
      out.request = rid; out.attempt = aid; out.admission = AdmissionDecision::oversized;
      out.reason = "request exceeds any batch budget";
      emit(ev, EventType::submit, rid, BatchId(), aid, meta.tenant, "oversized");
      return Result<SubmitOutcome>::ok(std::move(out));
    }

    if (policy_.fairness.enabled && fairness_.at_outstanding_cap(meta.tenant)) {
      // Deferred, not dropped: it waits with the rest and is placed once its
      // tenant is back under the cap.
      r.state = RequestState::waiting;
      a.state = RequestState::waiting;
      r.in_waiting = true;
      waiting_index_.add(r.key, rid);
      fairness_.note_submission(meta.tenant, meta.work.value);
      stats_.submitted++;
      stats_.deferred++;
      out.request = rid; out.attempt = aid; out.admission = AdmissionDecision::deferred;
      out.reason = "tenant outstanding cap reached";
      emit(ev, EventType::submit, rid, BatchId(), aid, meta.tenant, "deferred");
      return Result<SubmitOutcome>::ok(std::move(out));
    }

    r.state = RequestState::eligible;
    a.state = RequestState::eligible;
    r.in_waiting = true;
    waiting_index_.add(r.key, rid);
    stats_.submitted++;
    stats_.admitted++;
    fairness_.note_submission(meta.tenant, meta.work.value);
    out.request = rid; out.attempt = aid; out.admission = AdmissionDecision::admitted;
    out.reason = "admitted";
    emit(ev, EventType::submit, rid, BatchId(), aid, meta.tenant, "submitted");

    // Formation and sealing are driven explicitly by tick(); submission only
    // admits and enqueues so max-wait / deadline semantics are preserved.
    return Result<SubmitOutcome>::ok(std::move(out));
  }

  // ---- formation ----
  BatchFormer::FormingBatch to_former_batch(const BatchRec& b) {
    BatchFormer::FormingBatch fb;
    fb.batch = b.id;
    fb.key = b.key;
    fb.phase = b.phase;
    fb.formed_ns = b.formed_ns;
    fb.count = b.accum.count;
    fb.input_tokens = b.accum.input_tokens;
    fb.output_tokens = b.accum.output_tokens;
    fb.work = b.accum.work;
    fb.memory = b.accum.memory;
    fb.allowed_wait_ns = b.allowed_wait_ns;
    return fb;
  }

  TimePoint compute_allowed_wait(const BatchRec& b, TimePoint now) {
    TimePoint allowed = kNoDeadline;
    // The wait limits can be given in the constraints or in the wait policy;
    // the shorter one holds.
    for (const TimePoint limit : {policy_.constraints.global_max_wait_ns, policy_.wait.global_max_wait_ns}) {
      if (limit > 0) allowed = std::min(allowed, limit);
    }
    for (const auto& id : b.members) {
      auto* r = find_request(id);
      if (!r) continue;
      for (const auto* limits : {&policy_.wait.latency_max_wait_ns, &policy_.constraints.latency_waits_ns}) {
        auto it = limits->find(r->meta.latency);
        if (it != limits->end()) allowed = std::min(allowed, it->second);
      }
      if (r->meta.deadline.has_deadline()) {
        TimePoint rem = r->meta.deadline.remaining(now);
        if (rem >= 0) allowed = std::min(allowed, rem);
      }
    }
    if (policy_.wait.immediate_seal_when_solo && b.accum.count == 1) allowed = 0;
    return allowed;
  }

  void add_member_to_batch(BatchRec& b, const RequestId& id, TimePoint now,
                           std::vector<BatchEvent>& ev) {
    (void)now;
    auto* r = find_request(id);
    if (!r) return;
    b.members.push_back(id);
    b.accum.count = static_cast<std::uint32_t>(b.members.size());
    b.accum.input_tokens += r->meta.tokens.input;
    b.accum.output_tokens += r->meta.tokens.output;
    b.accum.work += r->meta.work.value;
    b.accum.memory += r->meta.memory_bytes;
    // The max-wait clock runs from the arrival of the member that has waited
    // longest, also when it joins late.
    b.formed_ns = std::min(b.formed_ns, r->submitted);
    r->state = RequestState::reserved;
    r->batch = b.id;
    r->in_waiting = false;
    if (b.members.empty()) {
      // first member will set descriptor below
    }
    if (b.members.size() == 1) b.descriptor = r->meta.descriptor;
    fairness_.note_placed(r->meta.tenant, r->meta.work.value);
    r->placed = true;
    stats_.reserved_now++;
    emit(ev, EventType::form, id, b.id, r->current_attempt, r->meta.tenant, "reserved");
  }

  std::uint32_t count_tenant(const BatchRec& b, TenantId t) {
    std::uint32_t n = 0;
    for (auto m : b.members) {
      auto* r = find_request(m);
      if (r && r->meta.tenant == t) n++;
    }
    return n;
  }

  BatchId make_forming(const CompatibilityKey& key, TimePoint now, std::vector<BatchEvent>& ev) {
    BatchId bid = nb();
    BatchRec& b = batches_[bid];
    b.id = bid;
    b.generation = ng();
    b.epoch = epoch_;
    b.state = BatchState::forming;
    b.key = key;
    b.formed_ns = now;
    b.seal_reason = SealReason::max_wait_elapsed;
    if (auto* bucket = waiting_index_.bucket(key); bucket && !bucket->empty()) {
      auto* r = find_request((*bucket)[0]);
      if (r) b.phase = r->meta.descriptor.phase;
    }
    forming_by_key_[key] = bid;
    stats_.forming_now++;
    fill_forming(bid, key, now, ev);
    // Nothing in the bucket could be placed (every candidate is capped or
    // expired): there is no batch to form yet.
    if (b.members.empty()) { drop_forming(bid, true); return BatchId(); }
    stats_.batches_formed++;
    b.allowed_wait_ns = compute_allowed_wait(b, now);
    // The max-wait clock starts when the batch began FORMING, i.e. the earliest
    // member arrival, not when the batch object was created this tick.
    TimePoint earliest = now;
    for (auto m : b.members) {
      auto* r = find_request(m);
      if (r && r->submitted < earliest) earliest = r->submitted;
    }
    b.formed_ns = earliest;
    return bid;
  }

  void fill_forming(const BatchId& bid, const CompatibilityKey& key, TimePoint now,
                    std::vector<BatchEvent>& ev) {
    auto* b = find_batch(bid);
    if (!b) return;
    auto* bucket = waiting_index_.bucket(key);
    if (!bucket) return;
    std::vector<RequestId> cands = *bucket;
    bool progress = true;
    while (progress) {
      progress = false;
      std::map<TenantId, std::vector<RequestId>> by_tenant;
      BatchFormer::FormingBatch fb = to_former_batch(*b);
      for (auto& id : cands) {
        auto* r = find_request(id);
        if (!r || !is_waiting_state(r->state)) continue;
        if (r->meta.deadline.expired(now)) continue;
        if (policy_.fairness.enabled && fairness_.at_outstanding_cap(r->meta.tenant)) continue;
        if (policy_.fairness.max_contribution_per_batch != 0 &&
            count_tenant(*b, r->meta.tenant) >= policy_.fairness.max_contribution_per_batch)
          continue;
        BatchFormer::Candidate c;
        c.request = id;
        c.tenant = r->meta.tenant;
        c.tokens = r->meta.tokens;
        c.work = r->meta.work;
        c.memory = r->meta.memory_bytes;
        c.deadline = r->meta.deadline;
        c.latency = r->meta.latency;
        c.arrived_ns = r->submitted;
        if (BatchFormer::fits(fb, c, policy_.constraints.budget)) by_tenant[r->meta.tenant].push_back(id);
      }
      if (by_tenant.empty()) break;
      std::vector<TenantId> tenants;
      for (auto& kv : by_tenant) tenants.push_back(kv.first);
      TenantId chosen = fairness_.select_next(tenants);
      auto& pool = by_tenant[chosen];
      std::sort(pool.begin(), pool.end(), [&](const RequestId& x, const RequestId& y) {
        auto* rx = find_request(x);
        auto* ry = find_request(y);
        if (!rx || !ry) return x.value < y.value;
        if (rx->submitted != ry->submitted) return rx->submitted < ry->submitted;
        return x.value < y.value;
      });
      RequestId pick = pool.front();
      add_member_to_batch(*b, pick, now, ev);
      waiting_index_.remove(key, pick);
      cands.erase(std::remove(cands.begin(), cands.end(), pick), cands.end());
      progress = true;
    }
  }

  bool do_seal(const BatchId& bid, SealReason reason, TimePoint now, std::vector<BatchEvent>& ev) {
    auto* b = find_batch(bid);
    if (!b || b->state != BatchState::forming) return false;
    if (b->members.empty()) return false;  // an empty batch has nothing to seal
    b->state = BatchState::sealed;
    b->seal_reason = reason;
    b->sealed_ns = now;
    for (auto m : b->members) {
      auto* r = find_request(m);
      if (!r) continue;
      if (r->state == RequestState::reserved) r->state = RequestState::batched;
      if (now > r->submitted) stats_.total_wait_time_ns += static_cast<double>(now - r->submitted);
    }
    // Only this batch's own entry goes: a split-off batch shares its key with
    // the key's current forming batch.
    auto fk = forming_by_key_.find(b->key);
    if (fk != forming_by_key_.end() && fk->second == bid) forming_by_key_.erase(fk);
    forming_extra_.erase(bid);
    sealed_order_.push_back(bid);
    if (stats_.forming_now > 0) stats_.forming_now--;
    stats_.batches_sealed++;
    emit(ev, EventType::seal, RequestId(), bid, AttemptId(), TenantId(), std::string(to_string(reason)));
    return true;
  }

  void recompute_accum(BatchRec& b) {
    b.accum = BatchAccum{};
    for (auto m : b.members) {
      auto* r = find_request(m);
      if (!r) continue;
      b.accum.count++;
      b.accum.input_tokens += r->meta.tokens.input;
      b.accum.output_tokens += r->meta.tokens.output;
      b.accum.work += r->meta.work.value;
      b.accum.memory += r->meta.memory_bytes;
    }
    if (!b.members.empty() && b.descriptor.model.value.empty()) {
      auto* r = find_request(b.members.front());
      if (r) b.descriptor = r->meta.descriptor;
    }
  }

  // A member that already has its outcome (it was cancelled after the seal) is
  // not reported again, so the outcome moves to the batch the member moves to.
  static void take_outcomes(BatchRec& to, const BatchRec& from) {
    for (auto m : to.members) {
      auto it = from.outcomes.find(m);
      if (it != from.outcomes.end()) to.outcomes[m] = it->second;
    }
  }

  BatchId do_split(const BatchId& bid, SplitReason reason, TimePoint now, std::vector<BatchEvent>& ev) {
    (void)now;
    if (!policy_.split.enabled) return BatchId();
    auto* b = find_batch(bid);
    if (!b) return BatchId();
    // Only a batch that has not been handed to a worker can be split.
    if (b->state != BatchState::forming && b->state != BatchState::sealed) return BatchId();
    std::size_t n = b->members.size();
    std::size_t half = n / 2;
    if (half == 0) return BatchId();

    std::vector<RequestId> first(b->members.begin(), b->members.begin() + half);
    std::vector<RequestId> second(b->members.begin() + half, b->members.end());

    BatchId child = nb();
    BatchRec& c = batches_[child];
    c.id = child;
    c.generation = b->generation;
    c.epoch = b->epoch;
    c.state = b->state;
    c.key = b->key;
    c.phase = b->phase;
    c.descriptor = b->descriptor;
    c.formed_ns = b->formed_ns;
    c.sealed_ns = b->sealed_ns;
    c.seal_reason = b->seal_reason;
    c.allowed_wait_ns = b->allowed_wait_ns;
    c.parents.push_back(bid);
    c.worker = b->worker;
    c.boot = b->boot;
    for (auto m : second) {
      auto* r = find_request(m);
      if (r) r->batch = child;
      c.members.push_back(m);
    }
    recompute_accum(c);
    take_outcomes(c, *b);
    b->children.push_back(child);

    if (b->state == BatchState::sealed) {
      // The sealed batch is superseded by two sealed batches, each owning its
      // half. Both are the parent's children; neither is the other's parent.
      BatchId firstid = nb();
      BatchRec& f = batches_[firstid];
      f.id = firstid;
      f.generation = b->generation;
      f.epoch = b->epoch;
      f.state = BatchState::sealed;
      f.key = b->key;
      f.phase = b->phase;
      f.descriptor = b->descriptor;
      f.members = first;
      f.formed_ns = b->formed_ns;
      f.sealed_ns = b->sealed_ns;
      f.seal_reason = b->seal_reason;
      f.allowed_wait_ns = b->allowed_wait_ns;
      f.worker = b->worker;
      f.boot = b->boot;
      f.parents.push_back(bid);
      for (auto m : first) {
        auto* r = find_request(m);
        if (r) r->batch = firstid;
      }
      recompute_accum(f);
      take_outcomes(f, *b);
      if (report_) report_->split_batches.push_back(firstid);
      b->children.push_back(firstid);
      b->state = BatchState::superseded;
      sealed_order_.erase(std::remove(sealed_order_.begin(), sealed_order_.end(), bid), sealed_order_.end());
      sealed_order_.push_back(firstid);
      sealed_order_.push_back(child);
      emit(ev, EventType::split, RequestId(), firstid, AttemptId(), TenantId(),
           std::string(to_string(reason)) + " first");
      emit(ev, EventType::split, RequestId(), child, AttemptId(), TenantId(),
           std::string(to_string(reason)) + " second");
    } else {
      b->members = first;
      recompute_accum(*b);
      forming_extra_.insert(child);
      stats_.forming_now++;
      emit(ev, EventType::split, RequestId(), child, AttemptId(), TenantId(),
           std::string(to_string(reason)));
    }
    stats_.batches_split++;
    if (report_) report_->split_batches.push_back(child);
    return child;
  }

  bool can_merge(const BatchRec& a, const BatchRec& b) {
    if (a.id == b.id) return false;
    if (a.key != b.key) return false;
    if (a.phase != b.phase) return false;
    if (a.state != b.state) return false;
    if (a.state != BatchState::sealed && a.state != BatchState::forming) return false;
    if (!policy_.merge.enabled) return false;
    if (policy_.merge.require_same_epoch && a.epoch != b.epoch) return false;
    std::uint32_t total = a.accum.count + b.accum.count;
    // A merged batch that no live worker could take would only be split again.
    const std::uint32_t max_sz = max_worker_batch_size();
    if (max_sz != 0 && total > max_sz) return false;
    BatchAccum load;
    load.count = total;
    load.input_tokens = a.accum.input_tokens + b.accum.input_tokens;
    load.output_tokens = a.accum.output_tokens + b.accum.output_tokens;
    load.work = a.accum.work + b.accum.work;
    load.memory = a.accum.memory + b.accum.memory;
    if (too_large_for_workers(a.descriptor, load)) return false;
    // Nor may merging give a tenant more of one batch than its share.
    const std::uint32_t share = policy_.fairness.max_contribution_per_batch;
    if (share != 0) {
      for (const auto* members : {&a.members, &b.members}) {
        for (auto m : *members) {
          auto* r = find_request(m);
          if (r && count_tenant(a, r->meta.tenant) + count_tenant(b, r->meta.tenant) > share) return false;
        }
      }
    }
    return policy_.constraints.budget.allows_add(
        0, 0, 0, 0, 0, total, load.input_tokens, load.output_tokens, load.work, load.memory);
  }

  BatchId do_merge(const BatchId& aid, const BatchId& bid, std::vector<BatchEvent>& ev) {
    auto* a = find_batch(aid);
    auto* b = find_batch(bid);
    if (!a || !b) return BatchId();
    if (!can_merge(*a, *b)) return BatchId();
    const bool forming = b->state == BatchState::forming;
    for (auto m : b->members) {
      auto* r = find_request(m);
      if (r) r->batch = aid;
      a->members.push_back(m);
    }
    // Two halves of one batch can come together again; neither is then its own
    // parent or child.
    for (auto p : b->parents) if (p != aid) a->parents.push_back(p);
    a->parents.push_back(bid);
    for (auto c : b->children) if (c != aid) a->children.push_back(c);
    recompute_accum(*a);
    take_outcomes(*a, *b);
    a->formed_ns = std::min(a->formed_ns, b->formed_ns);
    b->state = BatchState::superseded;
    sealed_order_.erase(std::remove(sealed_order_.begin(), sealed_order_.end(), bid), sealed_order_.end());
    if (forming) {
      // One forming batch remains where there were two.
      auto it = forming_by_key_.find(b->key);
      if (it != forming_by_key_.end() && it->second == bid) {
        it->second = aid;
        forming_extra_.erase(aid);
      }
      forming_extra_.erase(bid);
      if (stats_.forming_now > 0) stats_.forming_now--;
    }
    stats_.batches_merged++;
    if (report_) report_->merges.push_back(MergeOutcome{{aid, bid}, aid, MergeReason::policy, "merged"});
    emit(ev, EventType::merge, RequestId(), aid, AttemptId(), TenantId(), "merged");
    return aid;
  }

  // Every forming batch: the current one of each key, then the split-off ones.
  std::vector<BatchId> forming_batches() const {
    std::vector<BatchId> out;
    for (const auto& kv : forming_by_key_) out.push_back(kv.second);
    for (const auto& id : forming_extra_) out.push_back(id);
    return out;
  }

  void expire_locked(TimePoint now, std::vector<BatchEvent>& ev) {
    std::vector<RequestId> expired;
    for (auto& kv : waiting_index_.buckets()) {
      for (auto id : kv.second) {
        auto* r = find_request(id);
        if (r && r->meta.deadline.has_deadline() && r->meta.deadline.expired(now)) expired.push_back(id);
      }
    }
    for (auto id : expired) {
      auto* r = find_request(id);
      if (!r) continue;
      waiting_index_.remove(r->key, id);
      complete_request_terminal(id, CompletionStatus::expired, RequestState::expired, now, ev);
    }
    // Members of forming batches whose deadline passed leave their batch and
    // end expired, which is what happened to them.
    std::vector<RequestId> in_batch_expired;
    for (const auto& bid : forming_batches()) {
      auto* b = find_batch(bid);
      if (!b) continue;
      for (auto m : b->members) {
        auto* r = find_request(m);
        if (r && r->meta.deadline.has_deadline() && r->meta.deadline.expired(now))
          in_batch_expired.push_back(m);
      }
    }
    for (auto id : in_batch_expired) {
      auto* r = find_request(id);
      if (!r) continue;
      auto* b = find_batch(r->batch);
      if (!b || b->state != BatchState::forming) continue;
      auto& mem = b->members;
      mem.erase(std::remove(mem.begin(), mem.end(), id), mem.end());
      recompute_accum(*b);
      b->allowed_wait_ns = compute_allowed_wait(*b, now);
      if (b->members.empty()) drop_forming(b->id, false);
      complete_request_terminal(id, CompletionStatus::expired, RequestState::expired, now, ev);
    }
  }

  void complete_request_terminal(const RequestId& id, CompletionStatus status, RequestState state,
                                 TimePoint now, std::vector<BatchEvent>& ev) {
    auto* r = find_request(id);
    if (!r) return;
    if (is_request_terminal(r->state)) return;
    r->state = state;
    r->in_waiting = false;
    release_placed(*r);
    auto* a = find_attempt(r->current_attempt);
    if (a) { a->state = state; a->outcome = status; a->completed = now; }
    if (status == CompletionStatus::expired) {
      stats_.expired++;
      emit(ev, EventType::expire, id, r->batch, r->current_attempt, r->meta.tenant, "expired");
    } else if (status == CompletionStatus::cancelled) {
      stats_.cancelled++;
      emit(ev, EventType::cancel, id, r->batch, r->current_attempt, r->meta.tenant, "cancelled");
    } else {
      stats_.requests_completed++;
      emit(ev, EventType::complete, id, r->batch, r->current_attempt, r->meta.tenant,
           std::string(to_string(status)));
    }
  }

  void do_tick(TimePoint now, std::vector<BatchEvent>& ev) {
    expire_locked(now, ev);

    std::vector<CompatibilityKey> keys;
    for (const auto& kv : waiting_index_.buckets()) keys.push_back(kv.first);
    for (auto& key : keys) {
      if (forming_by_key_.find(key) == forming_by_key_.end()) {
        make_forming(key, now, ev);
      }
    }

    std::vector<std::pair<BatchId, SealReason>> to_seal;
    for (const auto& bid : forming_batches()) {
      auto* b = find_batch(bid);
      if (!b) continue;
      const bool current = forming_extra_.count(bid) == 0;
      if (current) fill_forming(bid, b->key, now, ev);
      // An empty forming batch is never sealed; it is dropped, and a later tick
      // forms a new one once something can be placed.
      if (b->members.empty()) { drop_forming(bid, false); continue; }
      b->allowed_wait_ns = compute_allowed_wait(*b, now);
      // Whatever still waits after the fill cannot join this batch: it does not
      // fit, or its tenant is at a limit that this very batch may be holding.
      // Waiting for it could go on for ever, so it is no candidate.
      auto decision = former_.decide(to_former_batch(*b), {}, now);
      if (decision.action == BatchFormer::Action::seal) to_seal.emplace_back(bid, decision.seal_reason);
    }
    for (const auto& item : to_seal) do_seal(item.first, item.second, now, ev);

    if (policy_.merge.enabled) {
      std::map<CompatibilityKey, std::vector<BatchId>> by_key;
      for (auto bid : sealed_order_) {
        auto* b = find_batch(bid);
        if (b && b->state == BatchState::sealed) by_key[b->key].push_back(bid);
      }
      // The cap is per cycle: it counts the merges of this tick, not every
      // merge the runtime has ever made.
      std::uint32_t merges_this_cycle = 0;
      for (auto& kv : by_key) {
        auto& v = kv.second;
        for (std::size_t i = 0; i + 1 < v.size() && merges_this_cycle < policy_.merge.max_merges_per_cycle; ++i) {
          if (!do_merge(v[i], v[i + 1], ev).is_null()) ++merges_this_cycle;
        }
      }
    }

    // Sealed batches larger than the smallest live worker limit, or with more
    // tokens, work or memory than any worker can take, are split, and the
    // halves split again while they are still too large.
    const std::uint32_t max_sz = max_worker_batch_size();
    bool again = true;
    for (std::uint32_t depth = 0; again && depth < std::max<std::uint32_t>(policy_.split.max_depth, 1); ++depth) {
      again = false;
      const std::vector<BatchId> order = sealed_order_;
      for (const auto& id : order) {
        auto* b = find_batch(id);
        if (!b || b->state != BatchState::sealed) continue;
        const bool too_many = max_sz != 0 && b->accum.count > max_sz;
        if (!too_many && !too_large_for_workers(b->descriptor, b->accum)) continue;
        const SplitReason why = too_many ? SplitReason::worker_batch_size_constraint : SplitReason::capacity_shrink;
        if (!do_split(id, why, now, ev).is_null()) again = true;
      }
    }
  }

  SealReason sealed_reason_for(const BatchId& bid) {
    auto* b = find_batch(bid);
    return b ? b->seal_reason : SealReason::max_wait_elapsed;
  }

  std::uint32_t max_worker_batch_size() {
    std::uint32_t m = 0;
    for (auto& kv : workers_) {
      if (!kv.second.live) continue;
      auto c = kv.second.cap.max_batch_size;
      if (c != 0 && (m == 0 || c < m)) m = c;
    }
    return m;
  }

  // ---- cancellation ----
  // The executor in `stop`, if any, is to be told to stop once the lock is
  // released: it may use the runtime itself.
  Result<void> do_cancel(const RequestId& id, CancellationReason reason, TimePoint now,
                         std::vector<BatchEvent>& ev, std::pair<BatchId, IExecutor*>& stop) {
    auto* r = find_request(id);
    if (!r) return Result<void>::err(ErrorCode::not_found, "request not found");
    if (is_request_terminal(r->state))
      return Result<void>::err(ErrorCode::invalid_state, "request already terminal");
    bool in_batch = r->state == RequestState::reserved || r->state == RequestState::batched ||
                    r->state == RequestState::dispatched || r->state == RequestState::running ||
                    r->state == RequestState::sealed;
    auto* a = find_attempt(r->current_attempt);
    if (!in_batch) {
      if (r->in_waiting) waiting_index_.remove(r->key, id);
      r->state = RequestState::cancelled;
      r->in_waiting = false;
      if (a) { a->state = RequestState::cancelled; a->outcome = CompletionStatus::cancelled; a->completed = now; }
      stats_.cancelled++;
      emit(ev, EventType::cancel, id, BatchId(), r->current_attempt, r->meta.tenant,
           std::string(to_string(reason)));
      return Result<void>::success();
    }
    auto* b = find_batch(r->batch);
    if (b && b->state == BatchState::forming) {
      auto& mem = b->members;
      mem.erase(std::remove(mem.begin(), mem.end(), id), mem.end());
      recompute_accum(*b);
      b->allowed_wait_ns = compute_allowed_wait(*b, now);
      const BatchId left = b->id;
      r->state = RequestState::cancelled;
      r->batch = BatchId();
      release_placed(*r);
      if (a) { a->state = RequestState::cancelled; a->outcome = CompletionStatus::cancelled; a->completed = now; }
      stats_.cancelled++;
      emit(ev, EventType::cancel, id, left, r->current_attempt, r->meta.tenant,
           std::string(to_string(reason)) + " before seal");
      if (b->members.empty()) drop_forming(left, false);
      return Result<void>::success();
    }
    if (b && (b->state == BatchState::sealed || is_in_flight(b->state))) {
      b->outcomes[id] = CompletionStatus::cancelled;
      r->state = RequestState::cancelled;
      release_placed(*r);
      if (a) { a->state = RequestState::cancelled; a->outcome = CompletionStatus::cancelled; a->completed = now; }
      stats_.cancelled++;
      emit(ev, EventType::cancel, id, b->id, r->current_attempt, r->meta.tenant,
           std::string(to_string(reason)) + " after seal");
      // Nobody waits for this batch any more: an executor that can stop does.
      auto run = local_runs_.find(b->id);
      if (run != local_runs_.end() && all_members_reported(*b)) {
        stop = {b->id, run->second};
        cancelling_.insert(b->id);
      }
      return Result<void>::success();
    }
    return Result<void>::err(ErrorCode::invalid_state, "cannot cancel request in this state");
  }

  // ---- retry ----
  Result<AttemptId> do_retry(const RequestId& id, TimePoint now, std::vector<BatchEvent>& ev) {
    auto* r = find_request(id);
    if (!r) return Result<AttemptId>::err(ErrorCode::not_found, "request not found");
    // Only a failed request has anything to retry. One that is waiting, in a
    // batch or running already has a live attempt, and completed or cancelled
    // work is never run again.
    if (r->state != RequestState::failed)
      return Result<AttemptId>::err(ErrorCode::invalid_state, "only a failed request can be retried");
    if (!policy_.retry.enabled)
      return Result<AttemptId>::err(ErrorCode::invalid_state, "retry disabled by policy");
    auto* a = find_attempt(r->current_attempt);
    std::uint32_t num = a ? a->number : 0;
    if (num >= policy_.retry.max_attempts)
      return Result<AttemptId>::err(ErrorCode::invalid_state, "retry budget exhausted");
    if (r->meta.deadline.has_deadline() && r->meta.deadline.remaining(now) <= policy_.retry.retry_deadline_gap_ns)
      return Result<AttemptId>::err(ErrorCode::deadline_expired, "deadline impossible for retry");
    AttemptId na = na_();
    AttemptRec& na_rec = attempts_[na];
    na_rec.id = na;
    na_rec.number = num + 1;
    na_rec.state = RequestState::eligible;
    r->current_attempt = na;
    r->attempts.push_back(na);
    r->state = RequestState::eligible;
    r->batch = BatchId();
    r->in_waiting = true;
    waiting_index_.add(r->key, id);
    stats_.requests_retried++;
    emit(ev, EventType::retry, id, BatchId(), na, r->meta.tenant, "retry");
    // The next tick() forms and seals; it is what reports the sealed batches.
    return Result<AttemptId>::ok(na);
  }

  // ---- completion ----
  Result<void> do_complete(const BatchCompletion& comp, TimePoint now, std::vector<BatchEvent>& ev) {
    if (comp.epoch != epoch_) {
      stats_.stale_rejections++;
      emit(ev, EventType::stale_reject, RequestId(), comp.batch, AttemptId(), TenantId(), "stale epoch");
      return Result<void>::err(ErrorCode::stale_epoch, "completion epoch mismatch");
    }
    auto w = workers_.find(comp.worker);
    if (w == workers_.end() || !w->second.live || w->second.boot != comp.boot) {
      stats_.stale_rejections++;
      emit(ev, EventType::stale_reject, RequestId(), comp.batch, AttemptId(), TenantId(), "stale worker");
      return Result<void>::err(ErrorCode::stale_worker, "completion worker/boot not current");
    }
    auto* b = find_batch(comp.batch);
    if (!b) {
      stats_.stale_rejections++;
      return Result<void>::err(ErrorCode::not_found, "batch not found");
    }
    if (b->generation != comp.generation) {
      stats_.stale_rejections++;
      emit(ev, EventType::stale_reject, RequestId(), comp.batch, AttemptId(), TenantId(), "stale generation");
      return Result<void>::err(ErrorCode::stale_attempt, "completion generation mismatch");
    }
    // Members may be reported over several completions, so a partially
    // completed batch still takes reports.
    if (!is_in_flight(b->state))
      return Result<void>::err(ErrorCode::invalid_state, "batch not running");
    // Only the worker the batch was dispatched to can report on it.
    if (b->worker != comp.worker || b->boot != comp.boot) {
      stats_.stale_rejections++;
      emit(ev, EventType::stale_reject, RequestId(), comp.batch, AttemptId(), TenantId(), "not the batch's worker");
      return Result<void>::err(ErrorCode::stale_worker, "batch was dispatched to another worker");
    }

    for (const auto& mc : comp.members) {
      auto* r = find_request(mc.request);
      if (!r) {
        emit(ev, EventType::stale_reject, mc.request, comp.batch, mc.attempt, TenantId(), "unknown request");
        continue;
      }
      if (r->current_attempt != mc.attempt) {
        stats_.stale_rejections++;
        emit(ev, EventType::stale_reject, mc.request, comp.batch, mc.attempt, r->meta.tenant, "stale attempt");
        continue;
      }
      // A report speaks for the members of its own batch and no others.
      if (r->batch != b->id) {
        stats_.stale_rejections++;
        emit(ev, EventType::stale_reject, mc.request, comp.batch, mc.attempt, r->meta.tenant, "not a member of this batch");
        continue;
      }
      auto* a = find_attempt(mc.attempt);
      if (!a) continue;
      if (a->state == RequestState::completed || a->state == RequestState::cancelled ||
          a->state == RequestState::expired || a->state == RequestState::failed)
        continue;
      apply_member_outcome(r, a, mc, now, ev);
    }

    if (all_members_reported(*b)) {
      b->state = BatchState::completed;
      b->completed_ns = now;
      stats_.batches_completed++;
      w->second.completed++;
    } else {
      b->state = BatchState::partially_completed;
    }
    return Result<void>::success();
  }

  void apply_member_outcome(RequestRec* r, AttemptRec* a, const MemberCompletion& mc,
                            TimePoint now, std::vector<BatchEvent>& ev) {
    auto* b = find_batch(r->batch);
    BatchId bid = r->batch;
    switch (mc.status) {
      case CompletionStatus::success: {
        r->state = RequestState::completed;
        r->authoritative_complete = true;
        a->state = RequestState::completed;
        a->outcome = CompletionStatus::success;
        a->result = mc.result;
        a->completed = now;
        if (b) { b->outcomes[mc.request] = CompletionStatus::success; b->member_results[mc.request] = mc.result; }
        stats_.requests_completed++;
        stats_.total_work_completed += r->meta.work.value;
        release_placed(*r);
        emit(ev, EventType::complete, r->id, bid, a->id, r->meta.tenant, "success");
        break;
      }
      case CompletionStatus::retryable_failure: {
        r->state = RequestState::failed;
        a->state = RequestState::failed;
        a->outcome = CompletionStatus::retryable_failure;
        a->error = mc.error_code;
        a->completed = now;
        if (b) { b->outcomes[mc.request] = CompletionStatus::retryable_failure; b->member_results[mc.request] = mc.error_message; }
        stats_.retryable_failures++;
        requeue_with_new_attempt(*r, *a, bid, now, ev, "retryable failure");
        break;
      }
      case CompletionStatus::non_retryable_failure: {
        r->state = RequestState::failed;
        a->state = RequestState::failed;
        a->outcome = CompletionStatus::non_retryable_failure;
        a->error = mc.error_code;
        a->completed = now;
        if (b) { b->outcomes[mc.request] = CompletionStatus::non_retryable_failure; b->member_results[mc.request] = mc.error_message; }
        release_placed(*r);
        emit(ev, EventType::complete, r->id, bid, a->id, r->meta.tenant, "non-retryable failure");
        break;
      }
      case CompletionStatus::cancelled: {
        r->state = RequestState::cancelled;
        a->state = RequestState::cancelled;
        a->outcome = CompletionStatus::cancelled;
        a->completed = now;
        if (b) b->outcomes[mc.request] = CompletionStatus::cancelled;
        stats_.cancelled++;
        release_placed(*r);
        emit(ev, EventType::cancel, r->id, bid, a->id, r->meta.tenant, "cancelled");
        break;
      }
      case CompletionStatus::expired: {
        r->state = RequestState::expired;
        a->state = RequestState::expired;
        a->outcome = CompletionStatus::expired;
        a->completed = now;
        if (b) b->outcomes[mc.request] = CompletionStatus::expired;
        stats_.expired++;
        release_placed(*r);
        emit(ev, EventType::expire, r->id, bid, a->id, r->meta.tenant, "expired");
        break;
      }
      case CompletionStatus::stale:
      case CompletionStatus::deferred: {
        // The worker did not run this member. It is not left dispatched with
        // nobody working on it: it goes back for another attempt.
        stats_.stale_rejections++;
        a->state = RequestState::failed;
        a->outcome = mc.status;
        a->completed = now;
        if (b) b->outcomes[mc.request] = mc.status;
        emit(ev, EventType::stale_reject, r->id, bid, a->id, r->meta.tenant, std::string(to_string(mc.status)));
        requeue_with_new_attempt(*r, *a, bid, now, ev, "not executed");
        break;
      }
    }
  }

  // ---- dispatch (in-process) ----
  // The execution itself lies between begin_local and finish_local and does not
  // hold the lock: other threads keep submitting and cancelling meanwhile, and
  // the executor may use the runtime itself.
  Result<BatchExecution> begin_local(const BatchId& bid, IExecutor& executor, TimePoint now,
                                     std::vector<BatchEvent>& ev) {
    auto* b = find_batch(bid);
    if (!b) return Result<BatchExecution>::err(ErrorCode::not_found, "batch not found");
    if (b->state != BatchState::sealed) return Result<BatchExecution>::err(ErrorCode::invalid_state, "batch not sealed");
    // Both checks come before anything runs: a batch is not executed for a
    // worker that cannot report on it, nor by one it does not fit.
    const WorkerId wid = executor.capability().worker;
    auto w = workers_.find(wid);
    if (w == workers_.end() || !w->second.live)
      return Result<BatchExecution>::err(ErrorCode::stale_worker, "executor's worker is not registered");
    if (!capability_allows(executor.capability(), *b))
      return Result<BatchExecution>::err(ErrorCode::batch_too_large, "batch exceeds the executor's capability");
    mark_dispatched(*b, wid, w->second.boot, now, ev);

    BatchExecution exec;
    fill_execution(*b, exec, now, ev);
    if (exec.members.empty()) {
      // Every member was cancelled or expired before dispatch: nothing to run.
      b->state = BatchState::completed;
      b->completed_ns = now;
      stats_.batches_completed++;
      return Result<BatchExecution>::ok(std::move(exec));
    }
    b->state = BatchState::running;
    for (const auto& mw : exec.members) {
      auto* r = find_request(mw.request);
      if (r && r->state == RequestState::dispatched) r->state = RequestState::running;
    }
    local_runs_[bid] = &executor;
    return Result<BatchExecution>::ok(std::move(exec));
  }

  Result<BatchId> finish_local(const BatchExecution& exec, Result<std::vector<MemberResult>> result,
                               TimePoint now, std::vector<BatchEvent>& ev) {
    local_runs_.erase(exec.batch);
    auto* b = find_batch(exec.batch);
    if (!b || b->generation != exec.generation || b->epoch != exec.epoch || !is_in_flight(b->state)) {
      stats_.stale_rejections++;
      emit(ev, EventType::stale_reject, RequestId(), exec.batch, AttemptId(), TenantId(), "batch taken back");
      return Result<BatchId>::err(ErrorCode::stale_epoch, "the batch was taken back while it ran");
    }
    if (!result.ok()) {
      auto err = result.error();
      for (const auto& mw : exec.members) {
        auto* r = find_request(mw.request);
        if (!r || r->current_attempt != mw.attempt || is_request_terminal(r->state)) continue;
        auto* a = find_attempt(mw.attempt);
        if (!a) continue;
        MemberCompletion mc;
        mc.request = mw.request;
        mc.attempt = mw.attempt;
        mc.status = CompletionStatus::retryable_failure;
        mc.error_code = err.code();
        mc.error_message = err.to_string();
        apply_member_outcome(r, a, mc, now, ev);
      }
      b->state = BatchState::failed;
      b->completed_ns = now;
      return Result<BatchId>::err(err.code(), "executor failed: " + err.message());
    }

    std::vector<MemberResult> results = result.move_value();
    BatchCompletion comp;
    comp.worker = b->worker;
    comp.boot = b->boot;
    comp.epoch = b->epoch;
    comp.generation = b->generation;
    comp.batch = b->id;
    std::set<AttemptId> answered;
    for (auto& mr : results) {
      answered.insert(mr.attempt);
      MemberCompletion mc;
      mc.request = mr.request;
      mc.attempt = mr.attempt;
      mc.status = CompletionStatus::success;
      mc.result = mr.output;
      comp.members.push_back(std::move(mc));
    }
    // A member the executor said nothing about did not run. Left out of the
    // report it would stay running for good.
    for (const auto& mw : exec.members) {
      if (answered.count(mw.attempt) != 0) continue;
      MemberCompletion mc;
      mc.request = mw.request;
      mc.attempt = mw.attempt;
      mc.status = CompletionStatus::retryable_failure;
      mc.error_code = ErrorCode::internal;
      mc.error_message = "the executor returned no result for this member";
      comp.members.push_back(std::move(mc));
    }
    auto cret = do_complete(comp, now, ev);
    if (!cret.ok()) return Result<BatchId>::err(cret.error().code(), cret.error().message());
    return Result<BatchId>::ok(b->id);
  }

  Result<BatchExecution> do_prepare_dispatch(const BatchId& batch, const WorkerId& worker,
                                             const WorkerBootId& boot, TimePoint now,
                                             std::vector<BatchEvent>& ev) {
    auto* b = find_batch(batch);
    if (!b) return Result<BatchExecution>::err(ErrorCode::not_found, "batch not found");
    if (b->state != BatchState::sealed)
      return Result<BatchExecution>::err(ErrorCode::invalid_state, "batch not sealed");
    auto w = workers_.find(worker);
    if (w == workers_.end() || !w->second.live || w->second.boot != boot)
      return Result<BatchExecution>::err(ErrorCode::stale_worker, "worker not current");
    if (!capability_allows(w->second.cap, *b))
      return Result<BatchExecution>::err(ErrorCode::batch_too_large, "batch exceeds the worker's capability");
    mark_dispatched(*b, worker, boot, now, ev);
    BatchExecution exec;
    fill_execution(*b, exec, now, ev);
    if (exec.members.empty()) {
      b->state = BatchState::completed;
      b->completed_ns = now;
      stats_.batches_completed++;
      return Result<BatchExecution>::err(ErrorCode::invalid_state, "batch has no member left to run");
    }
    return Result<BatchExecution>::ok(std::move(exec));
  }

  // ---- introspection ----
  BatchStats do_stats() const {
    BatchStats s = stats_;
    std::uint64_t waiting = 0, reserved = 0, running = 0;
    for (auto& kv : requests_) {
      auto st = kv.second.state;
      if (st == RequestState::eligible || st == RequestState::waiting) waiting++;
      if (st == RequestState::reserved) reserved++;
      if (st == RequestState::dispatched || st == RequestState::running) running++;
    }
    s.waiting_now = waiting;
    s.reserved_now = reserved;
    s.running_now = running;
    s.forming_now = stats_.forming_now;
    for (const auto& kv : fairness_.served_all()) s.fairness_served[std::to_string(kv.first.value)] = kv.second;
    return s;
  }

  PersistedRuntime build_persisted() const {
    PersistedRuntime rt;
    rt.epoch = epoch_;
    rt.next_request = next_request_;
    rt.next_batch = next_batch_;
    rt.next_attempt = next_attempt_;
    rt.next_generation = next_generation_;
    for (const auto& kv : requests_) {
      PersistedRequest pr;
      pr.id = kv.second.id;
      pr.tenant = kv.second.meta.tenant;
      pr.session = kv.second.meta.session;
      pr.sequence = kv.second.meta.sequence;
      pr.descriptor = kv.second.meta.descriptor;
      pr.tokens = kv.second.meta.tokens;
      pr.work = kv.second.meta.work;
      pr.memory_bytes = kv.second.meta.memory_bytes;
      pr.deadline = kv.second.meta.deadline;
      pr.latency = kv.second.meta.latency;
      pr.priority = kv.second.meta.priority;
      pr.payload = kv.second.meta.payload;
      pr.state = kv.second.state;
      pr.submitted_ns = kv.second.submitted;
      pr.batch = kv.second.batch;
      pr.current_attempt = kv.second.current_attempt;
      pr.attempt_ids = kv.second.attempts;
      rt.requests.push_back(std::move(pr));
    }
    for (const auto& kv : attempts_) {
      PersistedAttempt pa;
      pa.id = kv.second.id;
      pa.number = kv.second.number;
      pa.state = kv.second.state;
      pa.batch = kv.second.batch;
      pa.outcome = kv.second.outcome;
      pa.result = kv.second.result;
      pa.started = kv.second.started;
      pa.completed = kv.second.completed;
      rt.attempts.push_back(std::move(pa));
    }
    for (const auto& kv : batches_) {
      PersistedBatch pb;
      pb.id = kv.second.id;
      pb.generation = kv.second.generation;
      pb.epoch = kv.second.epoch;
      pb.state = kv.second.state;
      pb.key = kv.second.key;
      for (auto m : kv.second.members) {
        if (requests_.count(m) != 0) pb.members.push_back(m);  // not one that has been retired
      }
      pb.used = kv.second.accum;
      pb.formed_ns = kv.second.formed_ns;
      pb.sealed_ns = kv.second.sealed_ns;
      pb.dispatched_ns = kv.second.dispatched_ns;
      pb.completed_ns = kv.second.completed_ns;
      pb.seal_reason = kv.second.seal_reason;
      pb.worker = kv.second.worker;
      pb.boot = kv.second.boot;
      pb.parents = kv.second.parents;
      pb.children = kv.second.children;
      rt.batches.push_back(std::move(pb));
    }
    for (const auto& kv : fairness_.served_all())
      rt.fairness_served[std::to_string(kv.first.value)] = kv.second;
    return rt;
  }

  void load_persisted(PersistedRuntime rt, TimePoint now, std::vector<BatchEvent>& ev) {
    rebase_times(rt, now);
    local_runs_.clear();
    sweep_at_ = 0;
    stats_ = BatchStats{};
    epoch_ = rt.epoch;
    next_request_ = rt.next_request;
    next_batch_ = rt.next_batch;
    next_attempt_ = rt.next_attempt;
    next_generation_ = rt.next_generation;
    requests_.clear();
    attempts_.clear();
    batches_.clear();
    forming_by_key_.clear();
    forming_extra_.clear();
    stats_.forming_now = 0;
    sealed_order_.clear();
    waiting_index_.clear();
    for (const auto& pr : rt.requests) {
      RequestRec rec;
      rec.id = pr.id;
      rec.meta.tenant = pr.tenant;
      rec.meta.session = pr.session;
      rec.meta.sequence = pr.sequence;
      rec.meta.descriptor = pr.descriptor;
      rec.meta.tokens = pr.tokens;
      rec.meta.work = pr.work;
      rec.meta.memory_bytes = pr.memory_bytes;
      rec.meta.deadline = pr.deadline;
      rec.meta.latency = pr.latency;
      rec.meta.priority = pr.priority;
      rec.meta.payload = pr.payload;
      rec.state = pr.state;
      rec.submitted = pr.submitted_ns;
      rec.batch = pr.batch;
      rec.current_attempt = pr.current_attempt;
      rec.attempts = pr.attempt_ids;
      rec.key = CompatibilityKey::build(pr.descriptor);
      rec.in_waiting = is_waiting_state(pr.state);
      if (rec.in_waiting) waiting_index_.add(rec.key, pr.id);
      stats_.submitted++;
      if (pr.state == RequestState::completed) { stats_.requests_completed++; stats_.total_work_completed += pr.work.value; }
      else if (pr.state == RequestState::cancelled) stats_.cancelled++;
      else if (pr.state == RequestState::expired) stats_.expired++;
      else if (pr.state == RequestState::rejected) stats_.rejected++;
      if (pr.state != RequestState::rejected) stats_.admitted++;
      requests_[pr.id] = std::move(rec);
    }
    for (const auto& pa : rt.attempts) {
      AttemptRec a;
      a.id = pa.id;
      a.number = pa.number;
      a.state = pa.state;
      a.batch = pa.batch;
      a.outcome = pa.outcome;
      a.result = pa.result;
      a.started = pa.started;
      a.completed = pa.completed;
      attempts_[pa.id] = std::move(a);
    }
    for (const auto& pb : rt.batches) {
      BatchRec b;
      b.id = pb.id;
      b.generation = pb.generation;
      b.epoch = pb.epoch;
      b.state = pb.state;
      b.key = pb.key;
      b.members = pb.members;
      b.accum = pb.used;
      b.formed_ns = pb.formed_ns;
      b.sealed_ns = pb.sealed_ns;
      b.dispatched_ns = pb.dispatched_ns;
      b.completed_ns = pb.completed_ns;
      b.seal_reason = pb.seal_reason;
      b.worker = pb.worker;
      b.boot = pb.boot;
      b.parents = pb.parents;
      b.children = pb.children;
      if (!b.members.empty()) {
        auto* r = find_request(b.members.front());
        if (r) {
          b.descriptor = r->meta.descriptor;
          b.phase = r->meta.descriptor.phase;
        }
      }
      if (b.state == BatchState::forming) {
        // One forming batch per key takes new members; any other is a
        // split-off batch that only waits to be sealed.
        if (forming_by_key_.find(b.key) == forming_by_key_.end()) forming_by_key_[b.key] = b.id;
        else forming_extra_.insert(b.id);
        stats_.forming_now++;
      }
      if (b.state == BatchState::sealed) sealed_order_.push_back(b.id);
      if (b.state == BatchState::completed) stats_.batches_completed++;
      // The outcomes are not in the file, but what they were follows from the
      // members: one that finished here has its attempt's, and one that is now
      // elsewhere was given up. A batch without them would never be complete.
      if (!is_batch_terminal(b.state)) {
        for (auto m : b.members) {
          const auto* r = find_request(m);
          if (!r) continue;
          if (r->batch != b.id) {
            b.outcomes[m] = CompletionStatus::stale;
          } else if (is_request_terminal(r->state)) {
            const auto* a = find_attempt(r->current_attempt);
            b.outcomes[m] = a ? a->outcome : CompletionStatus::cancelled;
          }
        }
      }
      batches_[pb.id] = std::move(b);
    }
    fairness_.reset();
    for (const auto& kv : rt.fairness_served) {
      std::uint64_t v = 0;
      try {
        v = std::stoull(kv.first);
      } catch (...) {
        continue;
      }
      fairness_.restore_served(TenantId(v), kv.second);
    }
    // A request that sits in a batch holds its tenant's outstanding share again.
    for (auto& kv : requests_) {
      RequestRec& rec = kv.second;
      const bool in_batch = rec.state == RequestState::reserved || rec.state == RequestState::batched ||
                            rec.state == RequestState::sealed || rec.state == RequestState::dispatched ||
                            rec.state == RequestState::running;
      if (!in_batch) continue;
      const std::uint64_t served = fairness_.served(rec.meta.tenant);
      fairness_.note_placed(rec.meta.tenant, rec.meta.work.value);
      fairness_.restore_served(rec.meta.tenant, served);
      rec.placed = true;
    }
    // What ran inside the process that wrote the file ended with it, and so did
    // what a worker ran that has restarted since.
    for (auto& kv : batches_) {
      BatchRec& b = kv.second;
      if (!is_in_flight(b.state)) continue;
      auto w = workers_.find(b.worker);
      if (b.worker == WorkerId(0) || (w != workers_.end() && w->second.boot != b.boot))
        revoke_batch(b, now, ev, "recovered");
    }
    recovered_ = true;
  }

  // The times in a file are those of a monotonic clock, which starts over with
  // the machine. When the file is ahead of the clock, its times are moved so
  // that the newest is now; the waits and deadlines in it then keep their
  // length instead of lying in a far future.
  static void rebase_times(PersistedRuntime& rt, TimePoint now) {
    TimePoint newest = 0;
    for (const auto& r : rt.requests) newest = std::max(newest, r.submitted_ns);
    for (const auto& a : rt.attempts) newest = std::max({newest, a.started, a.completed});
    for (const auto& b : rt.batches) newest = std::max({newest, b.formed_ns, b.sealed_ns, b.dispatched_ns, b.completed_ns});
    if (newest <= now) return;
    const TimePoint back = newest - now;
    const auto move = [back](TimePoint& t) { if (t != 0) t -= back; };
    for (auto& r : rt.requests) {
      move(r.submitted_ns);
      if (r.deadline.has_deadline()) r.deadline.absolute_ns = std::max<TimePoint>(r.deadline.absolute_ns - back, 1);
    }
    for (auto& a : rt.attempts) { move(a.started); move(a.completed); }
    for (auto& b : rt.batches) { move(b.formed_ns); move(b.sealed_ns); move(b.dispatched_ns); move(b.completed_ns); }
  }
};

// =====================================================================
// BatchFabric public methods
// =====================================================================

BatchFabric::BatchFabric(const BatchFabricConfig& config)
    : impl_(std::make_unique<Impl>(config)) {}
BatchFabric::~BatchFabric() = default;

Result<void> BatchFabric::register_worker(const WorkerId& worker, const WorkerBootId& boot,
                                          const ExecutorCapability& cap) {
  std::vector<BatchEvent> ev;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    impl_->do_register_worker(worker, boot, cap, impl_->clock_->now(), ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return Result<void>::success();
}

Result<void> BatchFabric::worker_down(const WorkerId& worker, const WorkerBootId& boot, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  bool known = false;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    known = impl_->do_worker_down(worker, boot, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  if (!known) return Result<void>::err(ErrorCode::not_found, "worker not known under this boot");
  return Result<void>::success();
}

Result<SubmitOutcome> BatchFabric::submit(const RequestMetadata& meta, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  Result<SubmitOutcome> r;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    r = impl_->do_submit(meta, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return r;
}

Result<void> BatchFabric::cancel(const RequestId& request, CancellationReason reason, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  Result<void> r;
  std::pair<BatchId, IExecutor*> stop{BatchId(), nullptr};
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    r = impl_->do_cancel(request, reason, t, ev, stop);
  }
  if (stop.second != nullptr) {
    (void)stop.second->cancel(stop.first);
    std::lock_guard<std::mutex> g(impl_->mu_);
    impl_->cancelling_.erase(impl_->cancelling_.find(stop.first));
    impl_->cancel_done_.notify_all();
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return r;
}

Result<void> BatchFabric::complete(const BatchCompletion& completion, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  Result<void> r;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    r = impl_->do_complete(completion, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return r;
}

Result<void> BatchFabric::seal(const BatchId& batch, SealReason reason, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  bool ok = false;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    auto* b = impl_->find_batch(batch);
    if (b && b->state == BatchState::forming) ok = impl_->do_seal(batch, reason, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  if (!ok) return Result<void>::err(ErrorCode::invalid_state, "batch not forming or not found");
  return Result<void>::success();
}

Result<BatchId> BatchFabric::split(const BatchId& batch, SplitReason reason, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  BatchId child;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    child = impl_->do_split(batch, reason, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  if (child.is_null()) return Result<BatchId>::err(ErrorCode::split_required, "split not possible");
  return Result<BatchId>::ok(child);
}

Result<BatchId> BatchFabric::merge(const BatchId& a, const BatchId& b, MergeReason reason,
                                   TimePoint now) {
  (void)reason;
  (void)now;
  std::vector<BatchEvent> ev;
  BatchId merged;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    merged = impl_->do_merge(a, b, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  if (merged.is_null()) return Result<BatchId>::err(ErrorCode::merge_rejected, "merge not valid");
  return Result<BatchId>::ok(merged);
}

Result<AttemptId> BatchFabric::retry(const RequestId& request, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  Result<AttemptId> r;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    r = impl_->do_retry(request, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return r;
}

FormationReport BatchFabric::tick(TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  FormationReport rep;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    std::vector<BatchId> before = impl_->sealed_order_;
    impl_->report_ = &rep;
    impl_->do_tick(t, ev);
    impl_->report_ = nullptr;
    for (auto bid : impl_->sealed_order_) {
      if (std::find(before.begin(), before.end(), bid) == before.end())
        rep.sealed_batches.push_back(bid);
    }
    rep.forming = impl_->forming_by_key_.size();
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return rep;
}

Result<BatchId> BatchFabric::dispatch_and_run(const BatchId& batch, IExecutor& executor,
                                              TimePoint now) {
  std::vector<BatchEvent> ev;
  Result<BatchExecution> begun;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    begun = impl_->begin_local(batch, executor, resolve_now(impl_->clock_, now), ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  ev.clear();
  if (!begun.ok()) return Result<BatchId>::err(begun.error());
  const BatchExecution exec = begun.move_value();
  if (exec.members.empty()) return Result<BatchId>::ok(exec.batch);
  Result<std::vector<MemberResult>> result;
  try {
    result = executor.execute(exec);
  } catch (const std::exception& e) {
    result = Result<std::vector<MemberResult>>::err(ErrorCode::internal, std::string("the executor threw: ") + e.what());
  } catch (...) {
    result = Result<std::vector<MemberResult>>::err(ErrorCode::internal, "the executor threw");
  }
  Result<BatchId> r;
  {
    std::unique_lock<std::mutex> g(impl_->mu_);
    r = impl_->finish_local(exec, std::move(result), resolve_now(impl_->clock_, now), ev);
    // The caller may destroy the executor next, so a cancel() still in it ends first.
    impl_->cancel_done_.wait(g, [&] { return impl_->cancelling_.count(exec.batch) == 0; });
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return r;
}

Result<BatchExecution> BatchFabric::prepare_dispatch(const BatchId& batch, const WorkerId& worker,
                                                     const WorkerBootId& boot, TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  Result<BatchExecution> r;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    r = impl_->do_prepare_dispatch(batch, worker, boot, t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return r;
}

void BatchFabric::expire(TimePoint now) {
  TimePoint t = resolve_now(impl_->clock_, now);
  std::vector<BatchEvent> ev;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    impl_->expire_locked(t, ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
}

std::vector<BatchId> BatchFabric::sealed() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  return impl_->sealed_order_;
}

BatchStats BatchFabric::stats() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  return impl_->do_stats();
}

BatchSnapshot BatchFabric::snapshot() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  BatchSnapshot snap;
  snap.epoch = impl_->epoch_;
  snap.now = impl_->clock_->now();
  for (const auto& kv : impl_->batches_) {
    BatchSnapshotEntry e;
    e.batch = kv.second.id;
    e.generation = kv.second.generation;
    e.epoch = kv.second.epoch;
    e.state = kv.second.state;
    e.key = kv.second.key;
    e.member_count = kv.second.members.size();
    e.worker = kv.second.worker;
    e.boot = kv.second.boot;
    e.seal_reason = kv.second.seal_reason;
    snap.batches.push_back(std::move(e));
  }
  for (const auto& kv : impl_->requests_) {
    RequestSnapshotEntry e;
    e.request = kv.second.id;
    e.tenant = kv.second.meta.tenant;
    e.state = kv.second.state;
    e.batch = kv.second.batch;
    e.attempt = kv.second.current_attempt;
    e.attempt_number = 0;
    if (auto* a = impl_->find_attempt(kv.second.current_attempt)) e.attempt_number = a->number;
    e.expired = kv.second.meta.deadline.has_deadline() &&
                kv.second.meta.deadline.expired(impl_->clock_->now());
    snap.requests.push_back(std::move(e));
  }
  for (const auto& kv : impl_->workers_) {
    WorkerSnapshotEntry e;
    e.worker = kv.first;
    e.boot = kv.second.boot;
    e.live = kv.second.live;
    e.active_batch_count = impl_->active_batches(kv.first, kv.second.boot);
    e.completed_batches = kv.second.completed;
    snap.workers.push_back(std::move(e));
  }
  return snap;
}

ExplainResult BatchFabric::explain(const RequestId& id) const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  ExplainResult r;
  r.request = id;
  auto* req = impl_->find_request(id);
  if (!req) {
    r.summary = "unknown request";
    return r;
  }
  r.summary = "request=" + id.string() + " state=" + std::string(to_string(req->state)) +
              " phase=" + std::string(to_string(req->meta.descriptor.phase));
  r.entries.push_back({"compatibility",
                       "key=" + req->key.hex() + " canonical=" + canonical_string(req->meta.descriptor)});
  if (req->batch.is_null()) {
    if (req->state == RequestState::waiting || req->state == RequestState::eligible)
      r.entries.push_back({"formation", "waiting for compatible work under current policy"});
    else
      r.entries.push_back({"formation", "not currently in a batch"});
  } else {
    auto* b = impl_->find_batch(req->batch);
    if (b) {
      r.entries.push_back({"formation",
                           "joined batch=" + req->batch.string() +
                               " because CompatibilityKey matches (model/revision/adapter/phase/"
                               "shape/executor contract)"});
      r.entries.push_back({"batch", "batch state=" + std::string(to_string(b->state)) +
                                        " members=" + std::to_string(b->members.size())});
      if (b->state != BatchState::forming && b->state != BatchState::cancelled)
        r.entries.push_back({"seal", "sealed because " + std::string(to_string(b->seal_reason))});
      for (const auto& p : b->parents) {
        auto* source = impl_->find_batch(p);
        const bool halved = source && std::find(source->children.begin(), source->children.end(), b->id) != source->children.end();
        r.entries.push_back({halved ? "split" : "merge", (halved ? "split from batch=" : "merged with batch=") + p.string()});
      }
      if (!is_batch_terminal(b->state)) {
        for (const auto& kv : impl_->workers_) {
          const char* verdict = !kv.second.live ? "ineligible: not connected"
              : !Impl::capability_allows(kv.second.cap, *b) ? "ineligible: the batch exceeds its capability" : "eligible";
          r.entries.push_back({"worker", "worker=" + std::to_string(kv.first.value) + " " + verdict});
        }
      }
    }
  }
  for (const auto& kv : impl_->batches_) {
    const auto& b = kv.second;
    if (b.id == req->batch) continue;
    if (b.state == BatchState::forming || b.state == BatchState::sealed) {
      if (b.key != req->key) {
        CompatibilityDecision d = evaluate_compatibility(req->meta.descriptor, b.descriptor);
        r.entries.push_back({"formation", "did not join batch=" + b.id.string() +
                                              " because " + std::string(to_string(d))});
      }
    }
  }
  return r;
}

std::vector<RequestId> BatchFabric::waiting() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  std::vector<RequestId> out;
  for (const auto& kv : impl_->requests_) {
    auto st = kv.second.state;
    if (st == RequestState::eligible || st == RequestState::waiting || st == RequestState::reserved)
      out.push_back(kv.first);
  }
  return out;
}

std::vector<BatchId> BatchFabric::batches() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  std::vector<BatchId> out;
  for (const auto& kv : impl_->batches_) out.push_back(kv.first);
  return out;
}

std::vector<WorkerSnapshotEntry> BatchFabric::worker_list() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  std::vector<WorkerSnapshotEntry> out;
  for (const auto& kv : impl_->workers_) {
    WorkerSnapshotEntry e;
    e.worker = kv.first;
    e.boot = kv.second.boot;
    e.live = kv.second.live;
    e.active_batch_count = impl_->active_batches(kv.first, kv.second.boot);
    e.completed_batches = kv.second.completed;
    out.push_back(std::move(e));
  }
  return out;
}

std::size_t BatchFabric::count_in_state(RequestState s) const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  std::size_t n = 0;
  for (const auto& kv : impl_->requests_)
    if (kv.second.state == s) n++;
  return n;
}

void BatchFabric::roll_epoch() {
  std::vector<BatchEvent> ev;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    impl_->do_roll_epoch(impl_->clock_->now(), ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
}

BatchEpoch BatchFabric::epoch() const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  return impl_->epoch_;
}

Result<void> BatchFabric::persist_to(const std::string& path) const {
  std::lock_guard<std::mutex> g(impl_->mu_);
  PersistenceStore store;
  auto rt = impl_->build_persisted();
  return store.save(rt, path);
}

Result<void> BatchFabric::recover_from(const std::string& path) {
  PersistenceStore store;
  auto rt = store.load(path);
  if (!rt.ok()) return Result<void>::err(rt.error().code(), rt.error().message());
  std::vector<BatchEvent> ev;
  {
    std::lock_guard<std::mutex> g(impl_->mu_);
    impl_->load_persisted(rt.move_value(), impl_->clock_->now(), ev);
  }
  for (const auto& e : ev) impl_->events_->emit(e);
  return Result<void>::success();
}

std::shared_ptr<Clock> BatchFabric::clock() const { return impl_->clock_; }
const BatchPolicy& BatchFabric::policy() const { return impl_->policy_; }

}  // namespace batch_fabric
