#pragma once

// C includes
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <stdexcept>
#include <algorithm>
#include <iostream>
#include <string>

namespace util {
  using i32 = std::int32_t;
  using u32 = std::uint32_t;

  struct Logger {
    std::string name;

    Logger(std::string name) : name(name) { }
  
    std::ostream &log(const std::string &level) const {
       std::time_t time = std::time(NULL);
       return (std::cerr << "[" << this->name << "] [t=" << time << "] [" << level << "] ");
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

  const size_t RECV_BUF_SIZE = 2048;

  // TODO: Reliable socket, which re-connects automatically (for leader).
  struct Socket {
    int fd;
    bool opened;
    char *_recv_buf; // lazily-initialized, use recv_buf()

    Socket() : opened(false), _recv_buf(nullptr) { }

    Socket(Socket &&other) {
      fd = other.fd;
      opened = other.opened;
      _recv_buf = nullptr;

      other.fd = -1;
      other.opened = false;
    }

    void set_fd(int fd) {
      if (opened) {
        logger.info() << "Socket fd already set" << std::endl;
        return;
      }

      this->fd = fd;
      opened = true;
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

    void connect(const addrinfo *res) {
      if (opened) {
        logger.info() << "Socket already opened" << std::endl;
        return;
      }
      
      int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
      if (fd == -1) {
        throw std::runtime_error(std::string("socket: ") + strerror(errno));
      }

      set_fd(fd);

      if (::connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
        throw std::runtime_error(std::string("connect: ") + strerror(errno));
      }
    }

    void ensure_opened() {
      if (!opened) {
        throw std::runtime_error("Socket must be opened");
      }
    }

    void send(const void *buf, size_t n, int flags) {
      ensure_opened();

      auto buf_outer = buf;
      {
        const char *buf = (const char *) buf_outer;

        while (n > 0) {
          size_t cn = ::send(fd, buf, n, flags);
          if (cn == -1) {
            throw std::runtime_error("send() failed");
          }
          n -= cn;
          buf = buf + n;
        }
      }
    }

    size_t recv(void *buf, size_t n, int flags) {
      ensure_opened();

      return ::recv(fd, buf, n, flags);
    }

    void recv(std::string &buf, size_t n) {
      ensure_opened();

      buf.clear();

      while (n > 0) {
        i32 recv_len = ::recv(fd, recv_buf(), std::min(n, RECV_BUF_SIZE), 0);
        if (recv_len == -1) {
          throw std::runtime_error("recv() failed");
        }
        n -= recv_len;

        buf.append(recv_buf(), recv_len);
      }
    }

    void close() {
      if (opened) {
        ::close(fd);
        opened = false;
      }
    }

    ~Socket() {
      close();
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
