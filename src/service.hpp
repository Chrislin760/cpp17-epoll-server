#pragma once
#include <sys/eventfd.h>
#include <unistd.h>
#include <array>
#include <cerrno>
#include <charconv>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

class Fd {
    int n_;
public:
    explicit Fd(int n) : n_(n) {
        if (n < 0) throw std::system_error(errno, std::generic_category(), "fd");
    }
    ~Fd() { if (n_ >= 0) ::close(n_); }
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    Fd(Fd&& other) noexcept : n_(std::exchange(other.n_, -1)) {}
    int get() const { return n_; }
};

template<class T> bool number(const std::string& word, T& value) {
    const char *end = word.data() + word.size();
    auto res = std::from_chars(word.data(), end, value);
    return res.ec == std::errc{} && res.ptr == end;
}

// One latest signed reading per channel. No unbounded insertion by client key.
class Readings {
    std::array<std::optional<int32_t>, 256> values_{};
    std::mutex lock_;
public:
    std::string execute(const std::string& request) {
        std::istringstream in(request);
        std::string op, key, val, extra;
        unsigned channel;
        int32_t value;
        in >> op;
        if (op == "PING" && !(in >> extra)) return "PONG";
        if (!(in >> key) || !number(key, channel) || channel >= values_.size())
            return "ERR request";
        if (op == "PUT" && (in >> val) && number(val, value) && !(in >> extra)) {
            std::lock_guard<std::mutex> guard(lock_);
            values_[channel] = value;
            return "OK";
        }
        if (op == "GET" && !(in >> extra)) {
            std::lock_guard<std::mutex> guard(lock_);
            auto v = values_[channel];
            return v ? "VALUE " + std::to_string(*v) : "EMPTY";
        }
        return "ERR request";
    }
};

struct Message {
    uint64_t session;
    std::string text;
};

class Pool {
    Fd bell_{eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    Readings data_;
    std::mutex mu_;
    std::condition_variable ready_;
    std::deque<Message> jobs_, replies_;
    bool stop_ = false;
    std::vector<std::thread> threads_;

    void worker() {
        for (;;) {
            Message m;
            {
                std::unique_lock<std::mutex> lock(mu_);
                ready_.wait(lock, [&] { return stop_ || !jobs_.empty(); });
                if (jobs_.empty()) return;
                m = std::move(jobs_.front());
                jobs_.pop_front();
            }
            m.text = data_.execute(m.text);
            {
                std::lock_guard<std::mutex> lock(mu_);
                replies_.push_back(std::move(m));
            }
            // EAGAIN means a wake-up is already pending.
            uint64_t one = 1;
            while (write(bell_.get(), &one, sizeof one) < 0 && errno == EINTR) {}
        }
    }
    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stop_ = true;
        }
        ready_.notify_all();
        for (auto& thread : threads_) thread.join();
    }
public:
    Pool() {
        try {
            for (int i = 0; i < 2; ++i) threads_.emplace_back(&Pool::worker, this);
        } catch (...) { shutdown(); throw; }
    }
    ~Pool() { shutdown(); }
    int fd() const { return bell_.get(); }
    bool submit(Message m) {
        std::lock_guard<std::mutex> lock(mu_);
        if (jobs_.size() + replies_.size() >= 256) return false;
        jobs_.push_back(std::move(m));
        ready_.notify_one();
        return true;
    }
    std::deque<Message> drain() {
        uint64_t count;
        while (read(fd(), &count, sizeof count) < 0 && errno == EINTR) {}
        std::deque<Message> out;
        std::lock_guard<std::mutex> lock(mu_);
        replies_.swap(out);
        return out;
    }
};
