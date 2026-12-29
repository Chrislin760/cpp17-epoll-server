#include "service.hpp"
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <chrono>
#include <iostream>
#include <unordered_map>

using Clock = std::chrono::steady_clock;
constexpr uint64_t listener = 1, replies = 2, timer = 3;
constexpr size_t max_line = 128, max_clients = 512;

struct Client {
    Fd socket;
    std::string input, output;
    Clock::time_point last = Clock::now();
    bool closing = false;
    explicit Client(Fd fd) : socket(std::move(fd)) {}
};

void check(int result, const char* what) {
    if (result < 0) throw std::system_error(errno, std::generic_category(), what);
}

class Server {
    Fd ep_{epoll_create1(EPOLL_CLOEXEC)};
    Fd listen_{socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0)};
    Fd tick_{timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC)};
    Pool pool_;
    uint64_t next_ = timer + 1; // Independent of reusable file descriptors.
    std::unordered_map<uint64_t, Client> clients_;
    std::chrono::seconds idle_;

    void watch(int op, int fd, uint64_t id, uint32_t flags) {
        epoll_event ev{};
        ev.events = flags;
        ev.data.u64 = id;
        check(epoll_ctl(ep_.get(), op, fd, &ev), "epoll_ctl");
    }
    void accept_clients() {
        for (int i = 0; i < 32; ++i) {
            int fd = accept4(listen_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) return;
                if (errno == EINTR || errno == ECONNABORTED) continue;
                check(fd, "accept4");
            }
            Fd peer(fd);
            int yes = 1;
            check(setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes), "nodelay");
            if (clients_.size() >= max_clients) continue;
            uint64_t id = next_++;
            clients_.try_emplace(id, std::move(peer));
            watch(EPOLL_CTL_ADD, fd, id, EPOLLIN | EPOLLONESHOT);
        }
    }
    void arm(uint64_t id, Client& c, uint32_t flags) {
        watch(EPOLL_CTL_MOD, c.socket.get(), id, flags | EPOLLONESHOT);
    }
    // Exactly one job or reply in flight per session, even for pipelined input.
    void dispatch(uint64_t id, Client& c) {
        auto pos = c.input.find('\n');
        if ((pos == std::string::npos ? c.input.size() : pos) > max_line) {
            c.output = "ERR too-long\n";
            c.closing = true;
            arm(id, c, EPOLLOUT);
        } else if (pos == std::string::npos) {
            arm(id, c, EPOLLIN);
        } else {
            auto line = c.input.substr(0, pos);
            c.input.erase(0, pos + 1);
            if (!pool_.submit({id, std::move(line)})) {
                c.output = "ERR busy\n";
                arm(id, c, EPOLLOUT);
            }
        }
    }
    void io(uint64_t id, uint32_t flags) {
        auto it = clients_.find(id);
        if (it == clients_.end()) return;
        auto& c = it->second;
        if (flags & EPOLLERR) { clients_.erase(it); return; }
        char buf[2048];
        bool writing = !c.output.empty();
        int fd = c.socket.get();
        ssize_t n = writing ? send(fd, c.output.data(), c.output.size(), MSG_NOSIGNAL)
                            : recv(fd, buf, sizeof buf, 0);
        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (flags & EPOLLHUP) clients_.erase(it);
            else arm(id, c, writing ? EPOLLOUT : EPOLLIN);
            return;
        }
        if (n <= 0) { clients_.erase(it); return; }
        c.last = Clock::now();
        if (writing) {
            c.output.erase(0, size_t(n));
            if (!c.output.empty()) { arm(id, c, EPOLLOUT); return; }
            if (c.closing) { clients_.erase(it); return; }
        } else c.input.append(buf, size_t(n));
        dispatch(id, c);
    }
    void expire() {
        uint64_t n;
        if (read(tick_.get(), &n, sizeof n) < 0) return;
        auto now = Clock::now();
        for (auto i = clients_.begin(); i != clients_.end();) {
            if (now - i->second.last >= idle_) i = clients_.erase(i);
            else ++i;
        }
    }
public:
    Server(unsigned port, unsigned idle) : idle_(idle) {
        int yes = 1;
        check(setsockopt(listen_.get(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes), "reuse");
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        check(bind(listen_.get(), reinterpret_cast<sockaddr*>(&addr), sizeof addr), "bind");
        check(listen(listen_.get(), 128), "listen");
        socklen_t size = sizeof addr;
        check(getsockname(listen_.get(), reinterpret_cast<sockaddr*>(&addr), &size), "getsockname");
        itimerspec spec{{1, 0}, {1, 0}};
        check(timerfd_settime(tick_.get(), 0, &spec, nullptr), "timerfd");
        watch(EPOLL_CTL_ADD, listen_.get(), listener, EPOLLIN);
        watch(EPOLL_CTL_ADD, pool_.fd(), replies, EPOLLIN);
        watch(EPOLL_CTL_ADD, tick_.get(), timer, EPOLLIN);
        std::cout << "LISTEN 127.0.0.1:" << ntohs(addr.sin_port) << std::endl;
    }
    void run() {
        epoll_event events[64];
        for (;;) {
            int n = epoll_wait(ep_.get(), events, 64, -1);
            if (n < 0 && errno == EINTR) continue;
            check(n, "epoll_wait");
            for (int i = 0; i < n; ++i) {
                uint64_t id = events[i].data.u64;
                if (id == listener) accept_clients();
                else if (id == timer) expire();
                else if (id == replies) {
                    for (auto& m : pool_.drain()) {
                        auto it = clients_.find(m.session);
                        if (it == clients_.end()) continue;
                        auto& c = it->second;
                        c.output = std::move(m.text) + "\n";
                        arm(m.session, c, EPOLLOUT);
                    }
                } else io(id, events[i].events);
            }
        }
    }
};

int main(int argc, char** argv) try {
    unsigned port = 9000, idle = 30;
    if (argc > 3 || (argc > 1 && (!number(argv[1], port) || port > 65535)) ||
        (argc > 2 && (!number(argv[2], idle) || !idle || idle > 86400))) {
        std::cerr << "usage: server [port 0..65535] [idle_seconds 1..86400]\n";
        return 2;
    }
    Server(port, idle).run();
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
