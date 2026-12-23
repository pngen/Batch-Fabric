// Workers that go away, and the bound on finished records.
#include "batch_fabric/batch_fabric.hpp"
#include "testfw.hpp"
#include <cstdio>
#include <memory>

using namespace batch_fabric;

namespace {

RequestMetadata meta() {
  RequestMetadata m;
  m.tenant = TenantId(1);
  m.descriptor.model = ModelIdentity("m");
  m.descriptor.revision = ModelRevision("r");
  m.work.value = 1;
  return m;
}

int worker_down() {
  BatchFabricConfig cfg;
  cfg.clock = std::make_shared<SimulatedClock>(0);
  BatchFabric f(cfg);
  ExecutorCapability cap;
  cap.worker = WorkerId(5);
  REQUIRE(f.register_worker(WorkerId(5), WorkerBootId(1), cap).ok());
  REQUIRE(f.submit(meta()).ok());
  REQUIRE(f.tick().sealed_batches.size() == 1);
  REQUIRE(f.sealed().size() == 1);
  REQUIRE(f.prepare_dispatch(f.sealed().front(), WorkerId(5), WorkerBootId(1)).ok());
  CHECK(f.sealed().empty());
  CHECK(!f.worker_down(WorkerId(5), WorkerBootId(2)).ok());  // another boot
  CHECK_EQ(f.count_in_state(RequestState::dispatched), 1);
  CHECK(f.worker_down(WorkerId(5), WorkerBootId(1)).ok());
  CHECK_EQ(f.count_in_state(RequestState::eligible), 1);
  REQUIRE(f.tick().sealed_batches.size() == 1);
  CHECK(!f.prepare_dispatch(f.sealed().front(), WorkerId(5), WorkerBootId(1)).ok());  // it is offered nothing
  return 0;
}

int finished_records() {
  BatchFabricConfig cfg;
  cfg.clock = std::make_shared<SimulatedClock>(0);
  cfg.max_finished_records = 20;
  BatchFabric f(cfg);
  ExecutorCapability cap;
  CpuExecutor exec(cap);
  RequestId last;
  for (int i = 0; i < 500; ++i) {
    auto r = f.submit(meta());
    REQUIRE(r.ok());
    last = r.value().request;
    auto rep = f.tick();
    REQUIRE(rep.sealed_batches.size() == 1);
    REQUIRE(f.dispatch_and_run(rep.sealed_batches.front(), exec).ok());
  }
  const auto s = f.snapshot();
  CHECK(s.requests.size() >= 20 && s.requests.size() <= 30);
  CHECK(s.batches.size() >= 20 && s.batches.size() <= 30);
  CHECK(s.requests.back().request == last);
  CHECK_EQ(f.stats().requests_completed, 500);
  const char* path = "_bf_limits.bfstate";
  REQUIRE(f.persist_to(path).ok());
  BatchFabric next(cfg);
  CHECK(next.recover_from(path).ok());
  std::remove(path);
  return 0;
}

}  // namespace

int main() {
  worker_down();
  finished_records();
  return testfw::exit_code();
}
