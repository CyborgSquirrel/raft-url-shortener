#pragma once

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>

#include "proto.gen/cpp/main.pb.h"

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
      logger.error() << "Env '" << name << "' is NULL" << std::endl;
      std::exit(EXIT_FAILURE);
    }
    std::string env = env_cstr;
    return env;
  }

  const u32 RECV_BUF_SIZE = 2048;

  template <typename T>
  struct MessageReader {
    int sock_fd;

    std::string buf;
    char *recv_buf;
  
    MessageReader(int sock_fd) : sock_fd(sock_fd), recv_buf(new char[RECV_BUF_SIZE]) { }
    ~MessageReader() {
      delete[] recv_buf;
    }

    T read() {
      buf.clear();

      u32 len;
      recv(sock_fd, &len, sizeof len, 0);
      len = ntohl(len);

      while (len > 0) {
        i32 recv_len = recv(sock_fd, recv_buf, std::min(len, RECV_BUF_SIZE), 0);
        if (recv_len == -1) {
          logger.error() << "RIP" << std::endl;
          std::exit(EXIT_FAILURE);
        }
        len -= recv_len;

        buf.append(recv_buf, recv_len);
      }

      T msg;
      msg.ParseFromString(buf);

      return msg;
    }
  };

  template <typename T>
  struct MessageWriter {
    int sock_fd;

    std::string buf;

    MessageWriter(int sock_fd) : sock_fd(sock_fd), buf() { }

    void write(const T &msg) {
      buf.clear();
      msg.SerializeToString(&buf);

      u32 len_h = buf.size();
      u32 len_n = htonl(len_h);
      send(sock_fd, &len_n, sizeof len_n, 0);
      send(sock_fd, buf.c_str(), len_h, 0);
    }
  };
}
