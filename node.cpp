// Raft node

// C includes
#include <cstdlib>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>

// CPP includes
#include <chrono>
#include <condition_variable>
#include <exception>
#include <iostream>
#include <mutex>
#include <random>
#include <thread>

// Our includes
#include "util.hpp"

using namespace std::chrono_literals;
using util::u32;
using util::i32;
using util::logger;

thread_local int err;
const int BACKLOG = 10;

using unif = std::uniform_int_distribution<std::mt19937::result_type>;

// Random numbers
thread_local std::random_device dev;
thread_local std::mt19937 rng(dev());

// Exceptions
class NodeException : public std::exception { };

class AlreadyVotedException : public NodeException {
  virtual const char* what() const throw() {
    return "Already voted during this term";
  }
};

// Raft state
enum Role {
  Follower,
  Leader,
  Candiate,
};

std::mutex state_mx;
u32 raft_id;
u32 raft_term = 0;
auto raft_role = Role::Follower;
bool raft_voted = false;

bool try_cast_vote_for_term() {
  std::lock_guard<std::mutex> g(state_mx);
  if (raft_voted) {
    return false;
  }
  raft_voted = true;
  return true;
}

// Raft state worker
std::mutex election_timeout_mx;
std::condition_variable election_timeout_cv;
bool leader_alive = false;

void raft_state_worker() {
  while (true) {
    decltype(raft_role) role_aux;
    {
      std::lock_guard<std::mutex> g(state_mx);
      role_aux = raft_role;
    }

    switch (role_aux) {
      case Role::Leader: {
        // send pings to everyone
      } break;
      case Role::Follower: {
        auto election_timeout = std::chrono::milliseconds(unif(150, 300)(rng));
        logger.info() << "Following, election_timeout=" << election_timeout.count() << "ms" << std::endl;
        
        while (true) {
          std::unique_lock<std::mutex> g(election_timeout_mx);
          election_timeout_cv.wait_for(g, election_timeout, [](){ return leader_alive; });
          if (!leader_alive) {
            break;
          }
          leader_alive = false;
        }

        logger.info() << "Leader is unresponsive, time for an election!" << std::endl;
        {
          std::unique_lock<std::mutex> g(state_mx);
          raft_role = Role::Candiate;
          raft_term += 1;
        }
      } break;
      case Role::Candiate: {
        // Carry out election

        // Vote for myself
        bool success = false;
        if (!try_cast_vote_for_term()) {
          goto done;
        }

        // this should be cancellable
        // for each node
        // send ask for vote RPC

        done: if (success) {
          std::unique_lock<std::mutex> g(state_mx);
          raft_role = Role::Leader;
        } else {
          std::unique_lock<std::mutex> g(state_mx);
          raft_role = Role::Follower;
        }
      } break;
    }
  }
}

void client_worker(int sock_fd) {
  util::MessageReader reader(sock_fd);
  util::MessageWriter writer(sock_fd);

  while (true) {
    proto::MessageIn msg_in = reader.read();
    switch (msg_in.Content_case()) {
      case proto::MessageIn::ContentCase::kRequestVoteIn: {
        bool success = try_cast_vote_for_term();
        // TODO: Add other checks for vote
        
        logger.info() << "vote=" << success << " for id=" << msg_in.requestvotein().candidateid() << std::endl;

        std::lock_guard<std::mutex> g(state_mx);

        proto::MessageOut msg_out;
        msg_out.mutable_requestvoteout()->set_term(raft_term);
        msg_out.mutable_requestvoteout()->set_votegranted(success);
        
        writer.write(msg_out);
      } break;
      case proto::MessageIn::ContentCase::kAppendEntriesIn: {
        // make sure the leader is the one talking
        // update leader_alive
        // update term or whatever
      } break;
    }
  }
}

int main() {
  logger = util::Logger("node");

  std::cout << "Greetings, raft node speaking!" << std::endl;

  // Environment variables
  std::string port_str = util::getenv("NODE_PORT");

  // Listen on socket
  logger.info() << "Setting up socket..." << std::endl;

  /// getaddrinfo
  addrinfo hints, *res;

  std::memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  if ((err = getaddrinfo("0.0.0.0", port_str.c_str(), &hints, &res)) != 0) {
    logger.error() << "getaddrinfo: " << gai_strerror(err) << std::endl;
    std::exit(EXIT_FAILURE);
  }
  
  /// socket setup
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

  // Contact discovery service
  // TODO: Contact discovery service, and get addresses of nodes in cluster.
  // TODO: Ideally discovery service would hand us an ID, but for now it'll just
  // be randomly generated and hopefully unique.
  raft_id = unif(0, 1<<24)(rng);

  logger.info() << "raft_id=" << raft_id << std::endl;

  {
    std::thread t(raft_state_worker);
    t.detach();
  }

  // Listen for connections loop
  while (true) {
    sockaddr_storage client_addr;
    socklen_t client_addr_size;
    int client_sock_fd = accept(server_sock_fd, (sockaddr*) &client_addr, &client_addr_size);

    std::thread t(client_worker, client_sock_fd);
    t.detach();
  }
}
