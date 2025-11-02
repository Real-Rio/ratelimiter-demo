cmake_minimum_required(VERSION 3.10)
project(d-flowcontrol)

# 设置 C++ 标准
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 编译选项
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -pthread")

# 源文件
set(SOURCES
    priority_rate_limiter.cpp
)

# 头文件
set(HEADERS
    priority_rate_limiter.h
)

# 创建库
add_library(priority_rate_limiter STATIC ${SOURCES} ${HEADERS})


# 创建测试可执行文件
add_executable(test_priority test_priority.cpp)
target_link_libraries(test_priority priority_rate_limiter pthread)

# 安装规则
install(TARGETS priority_rate_limiter
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
)

install(FILES ${HEADERS} DESTINATION include)

