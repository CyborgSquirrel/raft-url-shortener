// Discovery service

// C includes
#include <arpa/inet.h>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>

// CPP includes
#include <iostream>
#include <thread>
#include <map>
#include <mutex>
#include <condition_variable>

// Our includes
#include "util.hpp"
#include "proto.gen/cpp/main.pb.h"

using util::logger;

std::mutex barrier_mx;
std::condition_variable barrier_cv;
util::i32 barrier;

std::mutex nodesIPs_mx;
std::condition_variable nodesIPs_cv;
util::u32 epoch = 1; // also protected by nodesIPs_mx
std::map<uint32_t, std::string> nodesIPs; // map of nodes' IPs

thread_local int err;
const int BACKLOG = 10;

// Unique ID for each node
// - curr_node_id = 0 reserved as NULL id
std::mutex id_mx;
uint32_t curr_node_id = 1; 

void client_worker(util::Socket sock, std::string ip) {
  try {
    util::MessageReader<proto::DiscoveryReq> reader(sock);
    util::MessageWriter<proto::DiscoveryResp> writer(sock);

    while (true) {
      proto::DiscoveryReq msg_req = reader.read();
      switch (msg_req.Content_case()) {
        case proto::DiscoveryReq::kNodeRegister: {
          auto node_register = msg_req.node_register();
          logger.debug() << "node_register.id()=" << node_register.id() << std::endl;
          logger.debug() << "node_register.ip_override()=" << node_register.ip_override() << std::endl;

          // NOTE: This is kinda sorta hacky, but what can you do -_-.
          if (!node_register.ip_override().empty())
          {
            ip = node_register.ip_override();
          }

          uint32_t node_id = node_register.id();

          // Generate a new id for node, if it needs one
          if (node_id == 0) {
            std::lock_guard<std::mutex> g(id_mx);
            node_id = curr_node_id;
            curr_node_id++;
          }

          { // Save node's id
            std::lock_guard<std::mutex> g(nodesIPs_mx);
            nodesIPs[node_id] = ip;
            nodesIPs_cv.notify_all();
            epoch += 1;
          }

          // Wait for all nodes to connect
          logger.info() << "Waiting for all nodes to connect..." << std::endl;
          {
            std::unique_lock<std::mutex> g(barrier_mx);
            barrier -= 1;
            barrier_cv.notify_all();
            barrier_cv.wait(g, [](){ return barrier <= 0; });
          }
          logger.info() << "All nodes have connected!" << std::endl;

          proto::DiscoveryResp msg_resp;
          {
            auto node_register = msg_resp.mutable_node_register();
            node_register->set_id(node_id);
          }
          writer.write(msg_resp);
        } break;
        case proto::DiscoveryReq::kNodeSubscribe: {
          goto updater_mode;
        } break;
        case proto::DiscoveryReq::kHelperSubscribe: {
          logger.info() << "Helper subscribed" << std::endl;

          // Send list of nodes to helper
          proto::DiscoveryResp msg_resp;
          {
            auto node_subscribe = msg_resp.mutable_node_subscribe();
            for (const auto &pair : nodesIPs) {
              auto node = node_subscribe->add_nodes();
              node->set_id(pair.first);
              node->set_ip(pair.second);
            }
          }
          writer.write(msg_resp);
        } break;
        default: {
          // logger.error() << "Unexpected message type " << msg_req.Content_case() << std::endl;
        } break;
      }
    }

    // Can only be entered through goto
    if (false) updater_mode: {
      logger.info() << "Switched to update mode" << std::endl;
    
      util::u32 my_epoch = 0;
      while (true) {
        // Wait for nodesIPs to be changed
        std::unique_lock<std::mutex> g(nodesIPs_mx);
        nodesIPs_cv.wait(g, [&](){ return epoch > my_epoch; });
        my_epoch = epoch;

        // Send update
        proto::DiscoveryResp msg_resp;
        {
          auto node_subscribe = msg_resp.mutable_node_subscribe();
          for (const auto &pair : nodesIPs) {
            auto node = node_subscribe->add_nodes();
            node->set_id(pair.first);
            node->set_ip(pair.second);
          }
        }
        writer.write(msg_resp);
      }
    }
  } catch (const util::SocketException &ex) {
    logger.error() << "SocketException: " << ex.what() << std::endl;
  }
}

int main() {
  // Pls kernel don't kill us on socket disconnect >:(, kthx!
  std::signal(SIGPIPE, SIG_IGN);

  logger = util::Logger("discovery");

  std::cout << "Greetings, discovery service speaking!" << std::endl;

  // Environment variables
  std::string port_str = util::getenv("DISCOVERY_PORT");
  barrier = std::atoi(util::getenv("NODES_NO").c_str());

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
