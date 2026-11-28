#include "tcpshm/tcpshm.hpp"
#include <cstdint>
#include <memory>

namespace {

struct OdrHandler
{
    void on_message(auto&, tcpshm::MsgView) noexcept {}
    void on_server_msg(tcpshm::MsgView) noexcept {}
};

} // namespace

// 在独立翻译单元中实例化 tcpshm 关键模板与内联函数，用于验证多 TU 链接 ODR 安全
bool odr_helper_smoke() {
    constexpr uint64_t fp = tcpshm::config_fingerprint<tcpshm::DefaultConfig>();
    static_assert(fp != 0);

    auto q = std::make_unique<tcpshm::SpscQueue<1024>>();
    if (auto tx = q->try_alloc(tcpshm::kFirstAppMsgType, sizeof(uint32_t))) {
        if (!tx->write_pod(uint32_t{7})) return false;
        tx->commit();
    } else {
        return false;
    }
    {
        auto rx = q->try_front();
        if (!rx || rx->read_as<uint32_t>() != 7u) return false;
    }

    OdrHandler h;
    tcpshm::PtcpQueue<1024> pq;
    tcpshm::Server<OdrHandler, tcpshm::DefaultConfig, tcpshm::BusyPoller> srv_busy(h, "odr_b", "/tmp");
    tcpshm::Client<OdrHandler> cli(h, "odr_c", "/tmp");
    (void)pq;
    (void)srv_busy;
    (void)cli;
    return true;
}
