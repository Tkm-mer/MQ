cmake_minimum_required(VERSION 3.10)
project(MQ)

set(CMAKE_CXX_STANDARD 11)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 设置编译选项
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g -Wall -Wextra")

# 设置包含目录
include_directories(${CMAKE_SOURCE_DIR}/third/include)
include_directories(${CMAKE_SOURCE_DIR}/mqcommon)

# 设置库目录
link_directories(${CMAKE_SOURCE_DIR}/third/lib)

# 查找依赖包
find_package(Protobuf REQUIRED)
find_package(SQLite3 REQUIRED)
find_package(Threads REQUIRED)

# 生成protobuf文件
set(PROTO_FILES ${CMAKE_SOURCE_DIR}/mqcommon/mq_msg.proto ${CMAKE_SOURCE_DIR}/mqcommon/mq_proto.proto)

foreach(proto_file ${PROTO_FILES})
    get_filename_component(proto_name ${proto_file} NAME_WE)
    add_custom_command(
        OUTPUT ${CMAKE_SOURCE_DIR}/mqcommon/${proto_name}.pb.cc ${CMAKE_SOURCE_DIR}/mqcommon/${proto_name}.pb.h
        COMMAND protoc --cpp_out=${CMAKE_SOURCE_DIR}/mqcommon ${proto_file}
        DEPENDS ${proto_file}
        COMMENT "Generating C++ from ${proto_file}"
    )
endforeach()

# 创建protobuf源文件列表
set(PB_SOURCES
    ${CMAKE_SOURCE_DIR}/mqcommon/mq_msg.pb.cc
    ${CMAKE_SOURCE_DIR}/mqcommon/mq_proto.pb.cc
)

# 创建通用库
add_library(mqcommon STATIC
    ${PB_SOURCES}
)

target_link_libraries(mqcommon
    protobuf
    sqlite3
    pthread
)

# 服务端可执行文件
add_executable(mqserver
    ${CMAKE_SOURCE_DIR}/mq_server/mq_server.cc
)

target_link_libraries(mqserver
    mqcommon
    muduo_net
    muduo_base
    protobuf
    sqlite3
    pthread
    z
)

# 客户端发布者
add_executable(publish_client
    ${CMAKE_SOURCE_DIR}/mq_client/mq_publish_client.cc
)

target_link_libraries(publish_client
    mqcommon
    muduo_net
    muduo_base
    protobuf
    pthread
    z
)

# 客户端消费者
add_executable(consume_client
    ${CMAKE_SOURCE_DIR}/mq_client/mq_consume_client.cc
)

target_link_libraries(consume_client
    mqcommon
    muduo_net
    muduo_base
    protobuf
    pthread
    z
)

# 测试程序
file(GLOB TEST_SOURCES "${CMAKE_SOURCE_DIR}/mqtest/*.cpp")
foreach(test_source ${TEST_SOURCES})
    get_filename_component(test_name ${test_source} NAME_WE)
    add_executable(${test_name} ${test_source})
    target_link_libraries(${test_name}
        mqcommon
        muduo_net
        muduo_base
        protobuf
        sqlite3
        pthread
        z
        gtest
        gtest_main
    )
endforeach()

# 安装目标
install(TARGETS mqserver publish_client consume_client
    RUNTIME DESTINATION bin
)

# 设置输出目录
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
