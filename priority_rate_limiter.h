#ifndef PRIORITY_RATE_LIMITER_H
#define PRIORITY_RATE_LIMITER_H

#include <atomic>
#include <chrono>
#include <mutex>
#include <thread>

/**
 * 优先级限流器
 * 支持两种请求类型：
 * 1. 在线用户请求（高优先级）
 * 2. 离线计算任务（低优先级）
 *
 * 在线请求优先获取令牌，剩余配额分配给离线任务
 */
class PriorityRateLimiter
{
public:
    /**
     * 请求类型
     */
    enum class RequestType
    {
        ONLINE, // 在线用户请求（高优先级）
        OFFLINE // 离线计算任务（低优先级）
    };

    /**
     * 构造函数
     * @param max_qps 系统总的最大 QPS
     */
    explicit PriorityRateLimiter(int max_qps);

    /**
     * 尝试获取令牌
     * @param type 请求类型
     * @return 是否成功获取令牌
     */
    bool tryAcquire(RequestType type);

    /**
     * 获取当前在线请求的 QPS
     */
    int getOnlineQPS() const;

    /**
     * 获取当前离线请求的 QPS
     */
    int getOfflineQPS() const;

    /**
     * 获取系统总的最大 QPS
     */
    int getMaxQPS() const;

private:
    /**
     * 补充共享令牌桶的令牌
     */
    void refillTokens();

    /**
     * 在线请求尝试获取令牌（优先）
     */
    bool tryAcquireOnline();

    /**
     * 离线请求尝试获取令牌（使用剩余配额）
     */
    bool tryAcquireOffline();

    /**
     * 清理采样窗口中的过期记录
     */
    void cleanupSamplingWindow();

    /**
     * 计算采样窗口内的实际 QPS
     * @param online_qps 输出：在线请求的 QPS
     * @param offline_qps 输出：离线请求的 QPS
     */
    void calculateSampledQPS(double &online_qps, double &offline_qps);

    int max_qps_;                                            // 系统总的最大 QPS
    double tokens_;                                          // 共享令牌桶的当前令牌数量
    std::mutex bucket_mutex_;                                // 保护共享令牌桶的互斥锁
    std::chrono::steady_clock::time_point last_refill_time_; // 上次补充令牌的时间

    // 统计信息（用于监控）
    std::atomic<int> online_success_count_;  // 在线请求成功计数
    std::atomic<int> offline_success_count_; // 离线请求成功计数
    std::atomic<int64_t> last_stat_time_;    // 上次统计时间（毫秒时间戳）
    std::atomic<int> current_online_qps_;    // 当前在线 QPS
    std::atomic<int> current_offline_qps_;   // 当前离线 QPS

    // 采样窗口：记录最近一段时间内的请求时间戳
    struct RequestRecord
    {
        std::chrono::steady_clock::time_point timestamp;
        bool is_online;
    };
    std::mutex sampling_mutex_;
    std::vector<RequestRecord> sampling_window_;   // 采样窗口（存储最近100ms的请求记录）
    static constexpr int SAMPLING_WINDOW_MS = 200; // 采样窗口大小（毫秒）

    // 动态限流策略：基于采样结果
    std::mutex strategy_mutex_;
    double estimated_online_qps_;                                     // 基于采样估计的在线 QPS
    double estimated_offline_qps_;                                    // 基于采样估计的离线 QPS
    std::chrono::steady_clock::time_point last_strategy_update_time_; // 上次策略更新时间
};

#endif // PRIORITY_RATE_LIMITER_H
