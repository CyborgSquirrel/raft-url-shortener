#pragma once

// C includes
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <ratio>
#include <sys/socket.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>

#include <stdexcept>
#include <algorithm>
#include <iostream>
#include <string>

namespace util {
  using namespace std::chrono_literals;
  
  using i32 = std::int32_t;
  using i64 = std::int64_t;

  using u32 = std::uint32_t;
  using u64 = std::uint64_t;

  struct Logger {
    std::string name;

    Logger(std::string name) : name(name) { }
  
    std::ostream &log(const std::string &level) const {
       std::time_t time = std::time(NULL);
       return (std::cerr << "[" << this->name << "] [t=" << time << "] [" << level << "] ");
    }

    std::ostream &debug() const {
      return this->log("debug");
    }

    std::ostream &info() const {
      return this->log("info");
    }

    std::ostream &error() const {
      return this->log("error");
    }
  };

  Logger logger("");

  std::string getenv(const std::string &name) {
    char *env_cstr = ::getenv(name.c_str());
    if (env_cstr == NULL) {
      throw std::runtime_error("env '" + name + "' is NULL");
    }
    std::string env = env_cstr;
    return env;
  }

  void getaddrinfo(
    const char *name,
    const char *service,
    const addrinfo *hints,
    addrinfo **res
  ) {
    int err = ::getaddrinfo(name, service, hints, res);
    if (err != 0) {
      throw std::runtime_error(std::string("getaddrinfo: ") + gai_strerror(err));
    }
  }

  class SocketException : public std::runtime_error {
    // C++ syntax strikes again ._.
    using std::runtime_error::runtime_error;
  };

  const size_t RECV_BUF_SIZE = 2048;

  struct Socket {
  private:
    int fd;
    bool _opened;
    u32 _timeout_ms;

    addrinfo *_res; // TODO: get rid of this, no longer necessary

    char *_recv_buf; // lazily-initialized, use recv_buf()

    void _connect() {
      if (_opened) {
        logger.info() << "Socket already opened" << std::endl;
        return;
      }

      int fd = -1;
      try {
        fd = socket(_res->ai_family, _res->ai_socktype, _res->ai_protocol);
        if (fd == -1) {
          throw SocketException(std::string("socket: ") + strerror(errno));
        }

        set_fd(fd);

        // Inspired from:
        // https://stackoverflow.com/a/61960339

        // Temporarily set socket to non-blocking mode
        int flags = fcntl(fd, F_GETFL, 0);
        if (flags < 0) {
          throw SocketException(std::string("fcntl: ") + strerror(errno));
        }

        if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
          throw SocketException(std::string("fcntl: ") + strerror(errno));
        }

        if (::connect(fd, _res->ai_addr, _res->ai_addrlen) < 0) {
          if (
               errno != EWOULDBLOCK
            && errno != EINPROGRESS
          ) {
            throw SocketException(std::string("connect: ") + strerror(errno));
          }

          auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(_timeout_ms);

          while (true) {
            auto now = std::chrono::steady_clock::now();
            if (now > deadline) {
              throw SocketException("Timed out");
            }

            auto leftover = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);

            pollfd pfds[] = { { .fd = fd, .events = POLLOUT } };
            int rc = poll(pfds, 1, leftover.count());
            if (rc > 0) {
              int error = 0;
              socklen_t len = sizeof error;
              int retval = getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len);
              if (retval == 0) {
                if (error == EINTR) {
                  continue;
                }
                if (error == 0) {
                  break;
                }
                throw SocketException(std::string("connect: ") + strerror(error));
              }
            }
            if (rc == 0) {
              throw SocketException("Timed out");
            }
          }
        }

        // Restore socket flags
        if (fcntl(fd, F_SETFL, flags) < 0) {
          throw SocketException(std::string("fcntl: ") + strerror(errno));
        }
      } catch (SocketException &ex) {
        logger.info() << "SocketException: " << ex.what() << std::endl;
        close();
        throw ex;
      }
    }

    void _set_res(addrinfo *res) {
      if (_res != nullptr) {
        freeaddrinfo(_res);
      }
      _res = res;
    }
  public:
    Socket()
      : fd(-1)
      , _opened(false)
      , _timeout_ms(100)
      , _res(nullptr)
      , _recv_buf(nullptr)
    { }

    Socket(Socket &&other) {
      fd = other.fd;
      _opened = other._opened;
      _timeout_ms = other._timeout_ms;
      _res = other._res;
      _recv_buf = other._recv_buf;

      other.fd = -1;
      other._opened = false;
      other._timeout_ms = 100;
      other._res = nullptr;
      other._recv_buf = nullptr;
    }

    bool opened() {
      return _opened;
    }

    void set_fd(int fd) {
      if (_opened) {
        logger.info() << "Socket fd already set" << std::endl;
        return;
      }

      this->fd = fd;
      _opened = true;
    }

    char *recv_buf() {
      if (_recv_buf == nullptr) {
        _recv_buf = new char[RECV_BUF_SIZE];
      }
      return _recv_buf;
    }

    void connect(const std::string &ip, const std::string &port) {
      addrinfo hints;
      addrinfo *res;

      std::memset(&hints, 0, sizeof hints);
      hints.ai_family = AF_INET;
      hints.ai_socktype = SOCK_STREAM;

      util::getaddrinfo(ip.c_str(), port.c_str(), &hints, &res);

      connect(res);
    }

    // Takes ownership of res.
    void connect(addrinfo *res) {
      if (_opened) {
        logger.info() << "Socket already opened" << std::endl;
        return;
      }

      _set_res(res);
      _connect();
    }

    void ensure_opened() {
      if (!_opened) {
        throw SocketException("Socket must be opened");
      }
    }

    void send(const void *buf, size_t n, int flags) {
      ensure_opened();

      auto buf_outer = buf;
      try {
        const char *buf = (const char *) buf_outer;

        while (n > 0) {
          size_t cn = ::send(fd, buf, n, flags);
          if (cn == -1) {
            throw SocketException("send() failed");
          }
          n -= cn;
          buf = buf + n;
        }
      } catch (const SocketException &ex) {
        close();
        logger.info() << "SocketException: " << ex.what() << std::endl;
        throw ex;
      }
    }

    size_t recv(void *buf, size_t n, int flags) {
      ensure_opened();

      size_t recv_len = ::recv(fd, buf, n, flags);

      try {
        if (recv_len == 0) {
          throw SocketException("socket closed");
        }
        if (recv_len == -1) {
          throw SocketException("recv() failed");
        }
      } catch (const SocketException &ex) {
        close();
      }

      return recv_len;
    }

    void recv(std::string &buf, size_t n) {
      ensure_opened();

      try {
        buf.clear();

        while (n > 0) {
          size_t recv_len = recv(recv_buf(), std::min(n, RECV_BUF_SIZE), 0);
          n -= recv_len;

          buf.append(recv_buf(), recv_len);
        }
      } catch (const SocketException &ex) {
        logger.info() << "SocketException: " << ex.what() << std::endl;
        throw ex;
      }
    }

    void close() {
      if (_opened) {
        ::close(fd);
        _opened = false;
      }
    }

    ~Socket() {
      close();
      _set_res(nullptr);
      if (_recv_buf != nullptr) {
        delete[] _recv_buf;
        _recv_buf = nullptr;
      }
    }
  };

  template <typename T>
  struct MessageReader {
    Socket &sock;
    std::string buf;
  
    MessageReader(Socket &sock) : sock(sock) { }

    T read() {
      buf.clear();

      u32 len;
      sock.recv(&len, sizeof len, 0);
      len = ntohl(len);

      sock.recv(buf, len);

      T msg;
      msg.ParseFromString(buf);

      return msg;
    }
  };

  template <typename T>
  struct MessageWriter {
    Socket &sock;
    std::string buf;

    MessageWriter(Socket &sock) : sock(sock), buf() { }

    void write(const T &msg) {
      buf.clear();
      msg.SerializeToString(&buf);

      u32 len_h = buf.size();
      u32 len_n = htonl(len_h);
      sock.send(&len_n, sizeof len_n, 0);
      sock.send(buf.c_str(), len_h, 0);
    }
  };
}
