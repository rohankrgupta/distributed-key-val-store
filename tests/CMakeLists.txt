add_executable(dkvs_unit_tests
  test_frame.cpp
  test_raft_log.cpp
  test_raft_messages.cpp
  test_election.cpp
  test_replication.cpp
  test_wal.cpp
  test_recovery.cpp
)
target_link_libraries(dkvs_unit_tests PRIVATE dkvs_core GTest::gtest_main)

include(GoogleTest)
gtest_discover_tests(dkvs_unit_tests)
