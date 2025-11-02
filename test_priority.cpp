#include "priority_rate_limiter.h"
#include <iostream>
#include <thread>
#include <vector>
#include <chrono>
#include <iomanip>
#include <atomic>
#include <cmath>

/**
 * 模拟在线请求
 * @param limiter 限流器
 * @param duration_seconds 运行时长（秒）
 * @param target_qps 目标 QPS
 * @param online_success 成功计数器（输出）
 * @param online_total 总请求数（输出）
 */
void simulateOnlineRequests(PriorityRateLimiter &limiter,
                            int duration_seconds,
                            double target_qps,
                            std::atomic<int> &online_success,
                            std::atomic<int> &online_total)
{
    auto start = std::chrono::steady_clock::now();
    // 计算每次请求的间隔（微秒）
    int64_t interval_us = static_cast<int64_t>(1000000.0 / target_qps);

    while (true)
    {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - start).count();
        if (elapsed >= duration_seconds)
        {
            break;
        }

        online_total.fetch_add(1, std::memory_order_relaxed);
        if (limiter.tryAcquire(PriorityRateLimiter::RequestType::ONLINE))
        {
            online_success.fetch_add(1, std::memory_order_relaxed);
        }

        // 按照目标 QPS 控制请求速率
        std::this_thread::sleep_for(std::chrono::microseconds(interval_us));
    }
}

/**
 * 模拟离线任务
 * @param limiter 限流器
 * @param duration_seconds 运行时长（秒）
 * @param target_qps 目标 QPS
 * @param offline_success 成功计数器（输出）
 * @param offline_total 总请求数（输出）
 */
void simulateOfflineTasks(PriorityRateLimiter &limiter,
                          int duration_seconds,
                          double target_qps,
                          std::atomic<int> &offline_success,
                          std::atomic<int> &offline_total)
{
    auto start = std::chrono::steady_clock::now();
    // 计算每次请求的间隔（微秒）
    int64_t interval_us = static_cast<int64_t>(1000000.0 / target_qps);

    while (true)
    {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - start).count();
        if (elapsed >= duration_seconds)
        {
            break;
        }

        offline_total.fetch_add(1, std::memory_order_relaxed);
        if (limiter.tryAcquire(PriorityRateLimiter::RequestType::OFFLINE))
        {
            offline_success.fetch_add(1, std::memory_order_relaxed);
        }

        // 按照目标 QPS 控制请求速率
        std::this_thread::sleep_for(std::chrono::microseconds(interval_us));
    }
}

/**
 * 监控并打印 QPS 统计
 */
void monitorQPS(PriorityRateLimiter &limiter, int duration_seconds)
{
    auto start = std::chrono::steady_clock::now();

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "\n时间(秒) | 在线QPS | 离线QPS | 总QPS | 在线成功率 | 离线成功率\n";
    std::cout << "---------|---------|---------|-------|------------|------------\n";

    while (true)
    {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - start).count();
        if (elapsed >= duration_seconds)
        {
            break;
        }

        std::this_thread::sleep_for(std::chrono::seconds(1));

        int online_qps = limiter.getOnlineQPS();
        int offline_qps = limiter.getOfflineQPS();
        int total_qps = online_qps + offline_qps;

        std::cout << std::setw(8) << elapsed << " | "
                  << std::setw(7) << online_qps << " | "
                  << std::setw(7) << offline_qps << " | "
                  << std::setw(5) << total_qps << " | "
                  << std::setw(10) << " - " << " | "
                  << std::setw(10) << " - " << "\n";
    }
}

/**
 * 测试不同在线 QPS 下的限流效果
 */
void testWithOnlineQPS(PriorityRateLimiter &limiter,
                       double online_target_qps,
                       int test_duration_seconds)
{
    std::cout << "\n"
              << std::string(80, '=') << "\n";
    std::cout << "测试场景：总 QPS = 200, 在线请求目标 QPS = "
              << online_target_qps << ", 离线任务目标 QPS = 300\n";
    std::cout << std::string(80, '=') << "\n";

    std::atomic<int> online_success(0);
    std::atomic<int> online_total(0);
    std::atomic<int> offline_success(0);
    std::atomic<int> offline_total(0);

    // 启动监控线程
    std::thread monitor_thread(monitorQPS, std::ref(limiter), test_duration_seconds);

    // 启动在线请求线程
    std::thread online_thread(simulateOnlineRequests,
                              std::ref(limiter),
                              test_duration_seconds,
                              online_target_qps,
                              std::ref(online_success),
                              std::ref(online_total));

    // 启动离线任务线程
    std::thread offline_thread(simulateOfflineTasks,
                               std::ref(limiter),
                               test_duration_seconds,
                               300.0, // 离线任务固定 300 QPS
                               std::ref(offline_success),
                               std::ref(offline_total));

    // 等待所有线程完成
    online_thread.join();
    offline_thread.join();
    monitor_thread.join();

    // 计算平均 QPS
    double online_avg_qps = static_cast<double>(online_success.load()) / test_duration_seconds;
    double offline_avg_qps = static_cast<double>(offline_success.load()) / test_duration_seconds;
    double total_avg_qps = online_avg_qps + offline_avg_qps;

    // 计算成功率
    double online_success_rate = online_total.load() > 0
                                     ? (static_cast<double>(online_success.load()) / online_total.load()) * 100.0
                                     : 0.0;
    double offline_success_rate = offline_total.load() > 0
                                      ? (static_cast<double>(offline_success.load()) / offline_total.load()) * 100.0
                                      : 0.0;

    std::cout << "\n测试结果统计：\n";
    std::cout << "  在线请求 - 成功: " << online_success.load()
              << ", 总计: " << online_total.load()
              << ", 平均 QPS: " << std::fixed << std::setprecision(2) << online_avg_qps
              << ", 成功率: " << online_success_rate << "%\n";
    std::cout << "  离线任务 - 成功: " << offline_success.load()
              << ", 总计: " << offline_total.load()
              << ", 平均 QPS: " << offline_avg_qps
              << ", 成功率: " << offline_success_rate << "%\n";
    std::cout << "  总 QPS: " << total_avg_qps
              << " (限制: 200, 超限: " << (total_avg_qps > 200.1 ? "是" : "否") << ")\n";

    // 验证总 QPS 不超过限制
    if (total_avg_qps > 200.1)
    {
        std::cout << "  ⚠️  警告：总 QPS 超过限制！\n";
    }
    else
    {
        std::cout << "  ✅ 总 QPS 符合限制要求\n";
    }

    // 验证在线请求优先级
    double expected_offline_qps = std::max(0.0, 200.0 - online_avg_qps);
    double offline_error = std::abs(offline_avg_qps - expected_offline_qps);
    if (offline_error < 100.0)
    { // 允许一定误差
        std::cout << "  ✅ 离线任务配额分配正确（预期: " << expected_offline_qps
                  << ", 实际: " << offline_avg_qps << "）\n";
    }
    else
    {
        std::cout << "  ⚠️  离线任务配额分配偏差较大（预期: " << expected_offline_qps
                  << ", 实际: " << offline_avg_qps << "）\n";
    }
}

int main()
{
    std::cout << "优先级限流系统测试程序\n";
    std::cout << "========================================\n";
    std::cout << "测试场景：总 QPS = 200\n";
    std::cout << "在线请求 QPS：从 10 到 200 变化\n";
    std::cout << "离线任务 QPS：固定为 300\n";
    std::cout << "========================================\n";

    // 创建限流器，总 QPS 为 200
    PriorityRateLimiter limiter(200);

    // 测试不同的在线 QPS 值
    std::vector<double> online_qps_values = {10, 50, 100, 200};
    // std::vector<double> online_qps_values = {100};
    int test_duration = 5; // 每个测试运行 5 秒

    for (double online_qps : online_qps_values)
    {
        // 创建新的限流器实例（重置状态）
        PriorityRateLimiter test_limiter(200);

        testWithOnlineQPS(test_limiter, online_qps, test_duration);

        // 测试间隔
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    std::cout << "\n"
              << std::string(80, '=') << "\n";
    std::cout << "所有测试完成！\n";
    std::cout << std::string(80, '=') << "\n";

    return 0;
}
