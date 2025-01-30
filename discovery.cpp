// Discovery service

// CPP includes
#include <iostream>
#include <thread>
#include <map>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <cstring>
#include <arpa/inet.h>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>

// Our includes
#include "util.hpp"
#include "proto.gen/cpp/main.pb.h"

using util::logger;

std::mutex barrier_mx;
std::condition_variable barrier_cv;
util::i32 barrier = 5;

std::mutex nodesIPs_mx;
std::map<std::string, uint32_t> nodesIPs; // Map of nodes' IPs
thread_local int err;
const int BACKLOG = 10;

// Unique ID for each node
// - curr_node_id = 0 reserved as NULL id
std::mutex id_mx;
uint32_t curr_node_id = 1; 

void client_worker(util::Socket sock, std::string ip) {
  util::MessageReader<proto::NodeOnboarding> reader(sock);
  util::MessageWriter<proto::NodeOnboarding> writer(sock);

  // Add IP to list of nodes
  uint32_t node_id;
  {
    std::lock_guard<std::mutex> g(nodesIPs_mx);

    if (nodesIPs.contains(ip)) {
      std::lock_guard<std::mutex> g(id_mx);
      nodesIPs[ip] = curr_node_id;
      curr_node_id++;
    }
    
    node_id = nodesIPs[ip];
  }

  // Wait for all nodes to connect
  {
    std::unique_lock<std::mutex> g(barrier_mx);
    barrier -= 1;
    barrier_cv.notify_all();
    barrier_cv.wait(g, [](){ return barrier <= 0; });
  }

  // Prepare the NodeOnboarding message
  proto::NodeOnboarding msg_out;
  {
    std::lock_guard<std::mutex> g(nodesIPs_mx);

    for (const auto &pair : nodesIPs) {
      if (pair.first != ip){
        msg_out.add_nodes(pair.first); // Add each IP to the message
      }
    }
  }

  // Add the unique ID to the message
  msg_out.set_id(node_id);

  // Send the message
  writer.write(msg_out);
}

int main() {
  logger = util::Logger("discovery");

  std::cout << "Greetings, discovery service speaking!" << std::endl;

  // Environment variables
  std::string port_str = util::getenv("DISCOVERY_PORT");

  logger.info() << "Setting up socket..." << std::endl;

  // getaddrinfo
  addrinfo hints, *res;

  std::memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if ((err = getaddrinfo("0.0.0.0", port_str.c_str(), &hints, &res)) != 0) {
    logger.error() << "getaddrinfo: " << gai_strerror(err) << std::endl;
    std::exit(EXIT_FAILURE);
  }

  // socket setup
  int server_sock_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if (bind(server_sock_fd, res->ai_addr, res->ai_addrlen) != 0) {
    logger.error() << "bind: " << strerror(errno) << std::endl;
    std::exit(EXIT_FAILURE);
  }

  /// don't reserve the address
  {
    int yes = 1;
    if (setsockopt(server_sock_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) != 0) {
      logger.error() << "setsockopt: " << strerror(errno) << std::endl;
      std::exit(EXIT_FAILURE);
    } 
  }

  listen(server_sock_fd, BACKLOG);

  // Accept connections
  while (true) {
    sockaddr_storage client_addr;
    socklen_t client_addr_size = sizeof(client_addr);
    int client_sock_fd = accept(server_sock_fd, (sockaddr*) &client_addr, &client_addr_size);

    // Convert IP to string
    char ipstr[INET_ADDRSTRLEN+1];
    sockaddr_in *s = (sockaddr_in *)&client_addr;
    inet_ntop(client_addr.ss_family, &s->sin_addr, ipstr, sizeof ipstr);
    std::string ip(ipstr);

    logger.info() << "Received connection from " << ip << ". That's that." << std::endl;

    util::Socket sock;
    sock.set_fd(client_sock_fd);

    std::thread t(client_worker, std::move(sock), ip);
    t.detach();
  }

}
