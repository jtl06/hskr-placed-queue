cmake_minimum_required(VERSION 3.16)
project(hskr_placed_queue VERSION 0.1.0 LANGUAGES CXX)

option(HSKR_PQ_BUILD_TESTS "Build the tests" ON)
option(HSKR_PQ_BUILD_BENCH "Build the benchmark" ON)
option(HSKR_PQ_BUILD_EXAMPLES "Build the examples" ON)
set(RIGTORP_INCLUDE "" CACHE PATH "Directory containing rigtorp/SPSCQueue.h (optional: adds it to the benchmark)")
set(MENGRAO_INCLUDE "" CACHE PATH "Directory containing MengRao's SPSCQueueOPT.h (optional: adds it to the benchmark)")

find_package(Threads REQUIRED)

add_library(placed_queue INTERFACE)
add_library(hskr::placed_queue ALIAS placed_queue)
target_include_directories(placed_queue INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:include>)
target_compile_features(placed_queue INTERFACE cxx_std_17)
target_link_libraries(placed_queue INTERFACE Threads::Threads)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release)
endif()

function(hskr_pq_program name source)
  add_executable(${name} ${source})
  target_link_libraries(${name} PRIVATE placed_queue)
  target_compile_options(${name} PRIVATE -Wall -Wextra)
endfunction()

if(HSKR_PQ_BUILD_TESTS)
  enable_testing()
  hskr_pq_program(test_placed_queue tests/test_placed_queue.cpp)
  # Without CPU arguments: two unpinned threads and queues that are not placed, so it runs anywhere.
  add_test(NAME test_placed_queue COMMAND test_placed_queue)
  # A lost message shows as a consumer that waits for ever: make that a failure, not a job that never ends.
  set_tests_properties(test_placed_queue PROPERTIES TIMEOUT 300)
  # The same test in a build with placed_queue_options::write_ahead (compiled out by default).
  hskr_pq_program(test_placed_queue_write_ahead tests/test_placed_queue.cpp)
  target_compile_definitions(test_placed_queue_write_ahead PRIVATE HSKR_PLACED_QUEUE_WRITE_AHEAD=8)
  add_test(NAME test_placed_queue_write_ahead COMMAND test_placed_queue_write_ahead)
  set_tests_properties(test_placed_queue_write_ahead PROPERTIES TIMEOUT 300)
  # The same test with the consumer's fetch of the slot after the next one compiled out (it is in by default).
  hskr_pq_program(test_placed_queue_no_fetch_behind tests/test_placed_queue.cpp)
  target_compile_definitions(test_placed_queue_no_fetch_behind PRIVATE HSKR_PLACED_QUEUE_FETCH_BEHIND=0)
  add_test(NAME test_placed_queue_no_fetch_behind COMMAND test_placed_queue_no_fetch_behind)
  set_tests_properties(test_placed_queue_no_fetch_behind PROPERTIES TIMEOUT 300)
endif()

if(HSKR_PQ_BUILD_BENCH)
  hskr_pq_program(bench_placed_queue bench/bench_placed_queue.cpp)
  # The other libraries assert in their hot paths: always a release build for them.
  target_compile_definitions(bench_placed_queue PRIVATE NDEBUG)
  target_compile_options(bench_placed_queue PRIVATE -O3)
  if(RIGTORP_INCLUDE)
    target_include_directories(bench_placed_queue PRIVATE ${RIGTORP_INCLUDE})
    target_compile_definitions(bench_placed_queue PRIVATE HSKR_BENCH_RIGTORP)
    if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
      target_compile_options(bench_placed_queue PRIVATE -Wno-interference-size)
    endif()
  endif()
  if(MENGRAO_INCLUDE)
    target_include_directories(bench_placed_queue PRIVATE ${MENGRAO_INCLUDE})
    target_compile_definitions(bench_placed_queue PRIVATE HSKR_BENCH_MENGRAO)
  endif()
endif()

if(HSKR_PQ_BUILD_EXAMPLES)
  hskr_pq_program(request_response examples/request_response.cpp)
endif()

include(GNUInstallDirs)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
