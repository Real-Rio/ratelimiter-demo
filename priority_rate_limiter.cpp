#include "priority_rate_limiter.h"
#include <algorithm>
#include <cmath>
#include <iostream>
#include <iomanip>

PriorityRateLimiter::PriorityRateLimiter(int max_qps)
    : max_qps_(max_qps), tokens_(static_cast<double>(max_qps)), online_success_count_(0), offline_success_count_(0), last_stat_time_(0), current_online_qps_(0), current_offline_qps_(0), estimated_online_qps_(0.0), estimated_offline_qps_(0.0)
{
    last_refill_time_ = std::chrono::steady_clock::now();
    last_strategy_update_time_ = std::chrono::steady_clock::now();

    // 初始化统计时间
    auto now = std::chrono::steady_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    last_stat_time_.store(ms);
}

void PriorityRateLimiter::refillTokens()
{
    auto now = std::chrono::steady_clock::now();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                       now - last_refill_time_)
                       .count();

    if (elapsed <= 0)
    {
        return;
    }

    // 计算应该补充的令牌数：每秒补充 max_qps_ 个令牌
    double tokens_to_add = (static_cast<double>(elapsed) / 1000.0) * max_qps_;
    tokens_ = std::min(static_cast<double>(max_qps_), tokens_ + tokens_to_add);
    last_refill_time_ = now;
}

void PriorityRateLimiter::cleanupSamplingWindow()
{
    auto now = std::chrono::steady_clock::now();
    auto cutoff_time = now - std::chrono::milliseconds(SAMPLING_WINDOW_MS);

    // 移除采样窗口中过期的记录
    sampling_window_.erase(
        std::remove_if(sampling_window_.begin(), sampling_window_.end(),
                       [cutoff_time](const RequestRecord &record)
                       {
                           return record.timestamp < cutoff_time;
                       }),
        sampling_window_.end());
}

void PriorityRateLimiter::calculateSampledQPS(double &online_qps, double &offline_qps)
{
    std::lock_guard<std::mutex> lock(sampling_mutex_);

    // 清理过期记录
    cleanupSamplingWindow();

    auto now = std::chrono::steady_clock::now();
    int online_count = 0;
    int offline_count = 0;

    // 统计采样窗口内的请求数
    for (const auto &record : sampling_window_)
    {
        if (record.timestamp >= now - std::chrono::milliseconds(SAMPLING_WINDOW_MS))
        {
            if (record.is_online)
            {
                online_count++;
            }
            else
            {
                offline_count++;
            }
        }
    }

    // 计算 QPS（基于采样窗口的实际时间跨度）
    double window_seconds = SAMPLING_WINDOW_MS / 1000.0;
    online_qps = static_cast<double>(online_count) / window_seconds;
    offline_qps = static_cast<double>(offline_count) / window_seconds;

    // 打印采样结果
    // std::cout << std::fixed << std::setprecision(2)
    //           << "[采样QPS] 在线: " << online_qps
    //           << ", 离线: " << offline_qps
    //           << ", 总计: " << (online_qps + offline_qps)
    //           << ", 窗口记录数(在线/离线): " << online_count << "/" << offline_count << std::endl;
}

bool PriorityRateLimiter::tryAcquireOnline()
{
    auto now = std::chrono::steady_clock::now();

    // 定期更新策略（每10ms更新一次）
    {
        std::lock_guard<std::mutex> strategy_lock(strategy_mutex_);
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                           now - last_strategy_update_time_)
                           .count();

        if (elapsed >= 10)
        {
            calculateSampledQPS(estimated_online_qps_, estimated_offline_qps_);
            last_strategy_update_time_ = now;
        }
    }

    // 获取当前估计的 QPS
    double current_online_qps = 0.0;
    double current_offline_qps = 0.0;
    {
        std::lock_guard<std::mutex> strategy_lock(strategy_mutex_);
        current_online_qps = estimated_online_qps_;
        current_offline_qps = estimated_offline_qps_;
    }

    // 计算预测的总 QPS
    double predicted_total_qps = current_online_qps + current_offline_qps;

    std::lock_guard<std::mutex> bucket_lock(bucket_mutex_);

    // 补充令牌
    refillTokens();

    // 检查是否有可用令牌
    if (tokens_ < 1.0)
    {
        return false;
    }

    // 在线请求优先策略：
    // 1. 如果预测的总 QPS 还没达到 max_qps，在线请求可以通过
    // 2. 即使总 QPS 已经达到 max_qps，在线请求也可以抢占离线请求的配额
    // 3. 但如果预测的总 QPS 已经明显超过 max_qps（超过10%），需要限制在线请求
    if (current_online_qps > static_cast<double>(max_qps_))
    {
        // 如果总 QPS 过高，需要限制在线请求的增长
        // 但保持在线请求优先，只要不超过太多就允许
        return false;
    }

    // 通过所有检查，消耗令牌
    tokens_ -= 1.0;

    // 更新统计信息
    online_success_count_.fetch_add(1, std::memory_order_relaxed);

    // 记录到采样窗口
    {
        std::lock_guard<std::mutex> sampling_lock(sampling_mutex_);
        cleanupSamplingWindow();
        sampling_window_.push_back({now, true});
    }

    return true;
}

bool PriorityRateLimiter::tryAcquireOffline()
{
    auto now = std::chrono::steady_clock::now();

    // 定期更新策略
    {
        std::lock_guard<std::mutex> strategy_lock(strategy_mutex_);
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                           now - last_strategy_update_time_)
                           .count();

        if (elapsed >= 10)
        {
            calculateSampledQPS(estimated_online_qps_, estimated_offline_qps_);
            last_strategy_update_time_ = now;
        }
    }

    // 获取当前估计的 QPS
    double current_online_qps = 0.0;
    double current_offline_qps = 0.0;
    {
        std::lock_guard<std::mutex> strategy_lock(strategy_mutex_);
        current_online_qps = estimated_online_qps_;
        current_offline_qps = estimated_offline_qps_;
    }

    // 计算预测的总 QPS
    double predicted_total_qps = current_online_qps + current_offline_qps;

    // 离线任务只能使用剩余配额
    // 剩余配额 = max_qps - 当前在线 QPS（基于采样结果）
    double available_for_offline = static_cast<double>(max_qps_) - current_online_qps;

    // 如果剩余配额不足，或者预测总 QPS 已经达到或超过限制，拒绝离线请求
    if (available_for_offline < 1.0 || predicted_total_qps >= static_cast<double>(max_qps_))
    {
        return false;
    }

    // std::cout << "[离线配额判定] 采样QPS: 在线=" << current_online_qps
    //           << "，离线=" << current_offline_qps
    //           << "，预测总QPS=" << predicted_total_qps
    //           << "，max_qps=" << max_qps_
    //           << std::endl;

    std::lock_guard<std::mutex> bucket_lock(bucket_mutex_);

    // 补充令牌
    refillTokens();

    // 检查是否有可用令牌
    if (tokens_ < 1.0)
    {
        return false;
    }

    // 再次检查配额（可能在线请求在此期间增加了）
    {
        std::lock_guard<std::mutex> strategy_lock(strategy_mutex_);
        calculateSampledQPS(current_online_qps, current_offline_qps);
    }

    double current_available = static_cast<double>(max_qps_) - current_online_qps;
    if (current_available < 1.0)
    {
        return false;
    }

    // 通过所有检查，消耗令牌
    tokens_ -= 1.0;
    offline_success_count_.fetch_add(1, std::memory_order_relaxed);

    // 记录到采样窗口
    {
        std::lock_guard<std::mutex> sampling_lock(sampling_mutex_);
        cleanupSamplingWindow();
        sampling_window_.push_back({now, false});
    }

    return true;
}

bool PriorityRateLimiter::tryAcquire(RequestType type)
{
    bool result = false;

    if (type == RequestType::ONLINE)
    {
        result = tryAcquireOnline();
    }
    else
    {
        result = tryAcquireOffline();
    }

    // 更新 QPS 统计（每秒更新一次）
    auto now = std::chrono::steady_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
    auto last_time = last_stat_time_.load(std::memory_order_relaxed);

    if (ms - last_time >= 1000)
    {
        // 计算过去一秒的 QPS
        int online_count = online_success_count_.exchange(0, std::memory_order_relaxed);
        int offline_count = offline_success_count_.exchange(0, std::memory_order_relaxed);

        current_online_qps_.store(online_count, std::memory_order_relaxed);
        current_offline_qps_.store(offline_count, std::memory_order_relaxed);
        last_stat_time_.store(ms, std::memory_order_relaxed);
    }

    return result;
}

int PriorityRateLimiter::getOnlineQPS() const
{
    return current_online_qps_.load(std::memory_order_relaxed);
}

int PriorityRateLimiter::getOfflineQPS() const
{
    return current_offline_qps_.load(std::memory_order_relaxed);
}

int PriorityRateLimiter::getMaxQPS() const
{
    return max_qps_;
}
