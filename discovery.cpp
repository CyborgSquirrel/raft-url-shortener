// Discovery service

// CPP includes
#include <iostream>
#include <thread>
#include <vector>
#include <mutex>
#include <cstring>
#include <arpa/inet.h>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>

// Our includes
#include "util.hpp"

using util::logger;

std::mutex nodesIPs_mx;
std::mutex id_mx;
std::vector<std::string> nodesIPs; // List of nodes' IPs
uint32_t node_id = 0; // Unique ID for each node
thread_local int err;
const int BACKLOG = 10;

// void client_worker(int sock_fd, std::string ip) {
//   util::MessageReader<proto::NodeOnboarding> reader(sock_fd);
//   util::MessageWriter<proto::NodeOnboarding> writer(sock_fd);

//   // Get IP address of the node
//   logger.info() << "Received connection from " << ip << std::endl;

//   // Add IP to list of nodes
//   {
//     std::lock_guard<std::mutex> g(nodesIPs_mx);
//     nodesIPs.push_back(ip);
//   }

//   // Prepare the NodeOnboarding message
//   proto::NodeOnboarding msg_out;
//   {
//     std::lock_guard<std::mutex> g(nodesIPs_mx);

//     for (const std::string& node_ip : nodesIPs) {
//       msg_out.add_nodes(node_ip); // Add each IP to the message
//     }
//   }

//   // Add the unique ID to the message
//   {
//     std::lock_guard<std::mutex> g(id_mx);
//     msg_out.set_id(node_id);
//     node_id++;
//   }

//   // Send the message
//   writer.write(msg_out);

//   close(sock_fd);
// }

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
    char ipstr[INET_ADDRSTRLEN+1] = "";
    sockaddr_in *s = (sockaddr_in *)&client_addr;
    inet_ntop(client_addr.ss_family, &s->sin_addr, ipstr, sizeof ipstr);
    std::string ip(ipstr);

    logger.info() << "Received connection from " << ip << ". That's that." << std::endl;

    // std::thread t(client_worker, client_sock_fd, ip);

    // t.detach();
  }

}
