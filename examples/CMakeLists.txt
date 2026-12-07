if(NOT TARGET iguana::iguana)
  set(_iguana_dir "${PROJECT_SOURCE_DIR}/third_party/iguana")
  if(NOT EXISTS "${_iguana_dir}/CMakeLists.txt")
    message(FATAL_ERROR
      "third_party/iguana not found. Run 'git submodule update --init --recursive' "
      "or configure with -DTCPSHM_BUILD_EXAMPLES=OFF.")
  endif()
  add_subdirectory("${_iguana_dir}" "${CMAKE_CURRENT_BINARY_DIR}/iguana" EXCLUDE_FROM_ALL)
endif()

function(tcpshm_add_example target src)
  add_executable(${target} ${src})
  target_link_libraries(${target} PRIVATE tcpshm::tcpshm iguana::iguana)
endfunction()

tcpshm_add_example(echo_client       echo_client.cpp)
tcpshm_add_example(echo_server       echo_server.cpp)
tcpshm_add_example(echo_server_async echo_server_async.cpp)
