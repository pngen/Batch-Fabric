add_executable(test_core test_core.cpp)
target_link_libraries(test_core PRIVATE BatchFabric)
add_test(NAME test_core COMMAND test_core)

add_executable(test_randomized test_randomized.cpp)
target_link_libraries(test_randomized PRIVATE BatchFabric)
add_test(NAME test_randomized COMMAND test_randomized)

add_executable(test_adversarial test_adversarial.cpp)
target_link_libraries(test_adversarial PRIVATE BatchFabric)
add_test(NAME test_adversarial COMMAND test_adversarial)

# The CUDA test needs the CUDA executor and the CUDA runtime headers, so it is
# only built when the CUDA executor is.
if(BATCH_FABRIC_BUILD_CUDA)
  add_executable(test_cuda test_cuda.cpp)
  target_link_libraries(test_cuda PRIVATE BatchFabric)
  add_test(NAME test_cuda COMMAND test_cuda)
endif()

add_executable(test_invariants test_invariants.cpp)
target_link_libraries(test_invariants PRIVATE BatchFabric)
add_test(NAME test_invariants COMMAND test_invariants)

add_executable(test_multiprocess test_multiprocess.cpp)
target_link_libraries(test_multiprocess PRIVATE BatchFabric)
add_test(NAME test_multiprocess COMMAND test_multiprocess)
add_executable(test_persistence test_persistence.cpp)
target_link_libraries(test_persistence PRIVATE BatchFabric)
add_test(NAME test_persistence COMMAND test_persistence)

add_executable(test_bench_smoke test_bench_smoke.cpp)
target_link_libraries(test_bench_smoke PRIVATE BatchFabric)
add_test(NAME test_bench_smoke COMMAND test_bench_smoke)

add_executable(test_limits test_limits.cpp)
target_link_libraries(test_limits PRIVATE BatchFabric)
add_test(NAME test_limits COMMAND test_limits)

add_executable(test_regressions test_regressions.cpp)
target_link_libraries(test_regressions PRIVATE BatchFabric)
if(TARGET batchfabric)
  add_dependencies(test_regressions batchfabric)
  target_compile_definitions(test_regressions PRIVATE BF_TEST_CLI="$<TARGET_FILE:batchfabric>")
endif()
add_test(NAME test_regressions COMMAND test_regressions)
