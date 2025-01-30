// Raft node

// C includes
#include <arpa/inet.h>
#include <cstdlib>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>

// CPP includes
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <mutex>
#include <random>
#include <thread>

// Our includes
#include "util.hpp"
#include "proto.gen/cpp/main.pb.h"

using namespace std::chrono_literals;
using util::u32;
using util::i32;
using util::logger;

thread_local int err;
const int BACKLOG = 10;
const std::string STATE_FILE = "/data/state";

using unif = std::uniform_int_distribution<std::mt19937::result_type>;

// Environment variables
std::string PORT_STR;
std::string DISCOVERY_PORT_STR;

// Random numbers
thread_local std::random_device dev;
thread_local std::mt19937 rng(dev());

// Raft state
enum Role {
  Follower,
  Leader,
  Candiate,
};

u32 raft_id;

std::mutex state_mx;
std::condition_variable state_cv;
u32 raft_term = 0;
auto raft_role = Role::Follower;
u32 raft_leader_id = 0;

const u32 raft_nodes_no = 5;
std::vector<std::string> node_IPs;

// Vote casting
std::mutex raft_voted_mx;
bool raft_voted = false;

// Returns true if the vote was successful, and false otherwise.
bool try_cast_vote_for_term() {
  std::lock_guard<std::mutex> g(raft_voted_mx);
  if (raft_voted) {
    return false;
  }
  raft_voted = true;
  return true;
}

// Returns true if the term is valid (i.e. >= our term), and false otherwise.
bool update_message_term(u32 term) {
  std::lock_guard<std::mutex> g(state_mx);
  if (term < raft_term) {
    return false;
  }
  if (term > raft_term) {
    {
      std::lock_guard<std::mutex> g(raft_voted_mx);
      raft_voted = false;
    }
    raft_leader_id = 0;
    raft_term = term;
    state_cv.notify_all();
  }
  return true;
}

void request_vote_worker(
  std::string ip,
  u32 &votes,
  std::mutex &votes_mx
) {
  util::Socket sock;
  sock.connect(ip, PORT_STR);

  util::MessageWriter<proto::MessageIn> writer(sock);
  util::MessageReader<proto::MessageOut> reader(sock);

  {
    logger.info() << "Asking for vote from '" << ip << "'" << std::endl;
    auto msg = proto::MessageIn();
    {
      auto requestvotein = msg.mutable_requestvotein();
      requestvotein->set_candidateid(raft_id);
      {
        std::lock_guard g(state_mx);
        requestvotein->set_term(raft_term);
      }
    }
    writer.write(msg);
  }

  {
    logger.info() << "Waiting for response from '" << ip << "'..." << std::endl;
    auto msg = reader.read();
    switch (msg.Content_case()) {
      case proto::MessageOut::kRequestVoteOut: {
        logger.info() << "Response from '" << ip << "': " << msg.requestvoteout().votegranted() << std::endl;
        if (!msg.requestvoteout().votegranted()) {
          return;
        }
      } break;
      default: {
        logger.error() << "Unexpected message type: " << msg.Content_case() << std::endl;
        return;
      }
    }
  }

  {
    std::lock_guard<std::mutex> g(votes_mx);
    votes += 1;
  }
}

void leader_heartbeat_worker(
  std::string ip,
  u32 my_raft_term
) {
  util::Socket sock;
  sock.connect(ip, PORT_STR);

  util::MessageWriter<proto::MessageIn> writer(sock);

  proto::MessageIn msg;
  {
    auto appendentriesin = msg.mutable_appendentriesin();
    appendentriesin->set_leaderid(raft_id);
    appendentriesin->set_term(my_raft_term);
  }

  while (true) {
    auto timeout = std::chrono::milliseconds(10);
    std::this_thread::sleep_for(timeout);

    // Check if the term has changes, and this worker is no longer necessary
    {
      std::lock_guard<std::mutex> g(state_mx);
      if (raft_term != my_raft_term) {
        return;
      }
    }

    writer.write(msg);
  }
}

// Raft state worker
std::mutex received_update_mx;
std::condition_variable received_update_cv;
bool received_update = false;

void raft_state_worker() {
  u32 my_raft_term;
  {
    std::lock_guard<std::mutex> g(state_mx);
    my_raft_term = raft_term;
  }

  while (true) {
    switch (raft_role) {
      case Role::Leader: {
        // Spawn heartbeat threads
        for (const auto &ip : node_IPs) {
          std::thread t(leader_heartbeat_worker, ip, my_raft_term);
          t.detach();
        }

        // Wait for us to be demoted from leader
        {
          std::unique_lock<std::mutex> g(state_mx);
          state_cv.wait(g, [&](){ return raft_term != my_raft_term; });
          my_raft_term = raft_term;
          raft_role = Role::Follower;
        }
      } break;
      case Role::Follower: {
        auto election_timeout = std::chrono::milliseconds(unif(150, 300)(rng));
        logger.info() << "Following, election_timeout=" << election_timeout.count() << "ms" << std::endl;
        
        // Wait for election timeout to run out
        while (true) {
          std::unique_lock<std::mutex> g(received_update_mx);
          received_update_cv.wait_for(g, election_timeout, [](){ return received_update; });
          if (!received_update) {
            break;
          }
          received_update = false;
        }

        logger.info() << "Leader is unresponsive, time for an election!" << std::endl;
        my_raft_term += 1;
        update_message_term(my_raft_term);

        {
          std::lock_guard<std::mutex> g(state_mx);
          raft_role = Role::Candiate;
        }
      } break;
      case Role::Candiate: {
        // Carry out election

        // Vote for myself
        bool success = false;
        std::mutex votes_mx;
        u32 votes = 0;
        if (!try_cast_vote_for_term()) {
          goto done;
        }
        votes += 1;

        // TODO: Add way to forfeit election, for situations when leader with
        // higher term pops up.

        // Ask everyone to vote for me
        {
          std::vector<std::thread> threads;
          for (const auto &ip : node_IPs) {
            std::thread t(
              request_vote_worker,
              ip,
              std::ref(votes),
              std::ref(votes_mx)
            );
            threads.push_back(std::move(t));
          }
          for (auto &t : threads) {
            t.join();
          }
        }

        // Check if I won the vote
        if (votes >= (raft_nodes_no+1)/2) {
          logger.info() << "I won the vote!" << std::endl;
          success = true;
        }

        done: {
          std::unique_lock<std::mutex> g(state_mx);
          if (success) {
            raft_role = Role::Leader;
            raft_leader_id = raft_id;
          } else {
            raft_role = Role::Follower;
          }
          state_cv.notify_all();
        }
      } break;
    }
  }
}

void handle_received_update() {
  std::lock_guard<std::mutex> g(received_update_mx);
  received_update = true;
  received_update_cv.notify_all();
  logger.info() << "Received update" << std::endl;
}

void client_worker(util::Socket sock) {
  util::MessageReader<proto::MessageIn> reader(sock);
  util::MessageWriter<proto::MessageOut> writer(sock);

  while (true) {
    proto::MessageIn msg_in = reader.read();
    switch (msg_in.Content_case()) {
      case proto::MessageIn::ContentCase::kRequestVoteIn: {
        auto requestvotein = msg_in.requestvotein();
        if (!update_message_term(requestvotein.term())) {
          continue;
        }
        handle_received_update();
          
        bool success = try_cast_vote_for_term();

        // TODO: Add other checks for vote
        
        logger.info() << "vote=" << success << " for id=" << requestvotein.candidateid() << std::endl;

        proto::MessageOut msg_out;
        {
          auto requestvoteout = msg_out.mutable_requestvoteout();
          {
            std::lock_guard<std::mutex> g(state_mx);
            requestvoteout->set_term(raft_term);
          }
          requestvoteout->set_votegranted(success);
        }
        
        writer.write(msg_out);
      } break;
      case proto::MessageIn::ContentCase::kAppendEntriesIn: {
        auto appendentriesin = msg_in.appendentriesin();
        if (!update_message_term(appendentriesin.term())) {
          continue;
        }
        handle_received_update();

        {
          std::lock_guard<std::mutex> g(state_mx);
          raft_leader_id = appendentriesin.leaderid();
        }
      } break;
      default: {
        logger.error() << "Unexpected message type: " << msg_in.Content_case() << std::endl;
      } break;
    }
  }
}

void client_listener_worker() {
  // Listen on socket
  logger.info() << "Setting up socket..." << std::endl;

  /// getaddrinfo
  addrinfo hints, *res;

  std::memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  util::getaddrinfo("0.0.0.0", PORT_STR.c_str(), &hints, &res);
  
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

  // Listen for connections loop
  while (true) {
    logger.info() << "Waiting for connection..." << std::endl;
    sockaddr_storage client_addr;
    socklen_t client_addr_size = sizeof client_addr;
    int client_sock_fd = accept(server_sock_fd, (sockaddr*) &client_addr, &client_addr_size);

    {
      // Convert IP to string
      char ipstr[INET_ADDRSTRLEN+1];
      sockaddr_in *s = (sockaddr_in *)&client_addr;
      inet_ntop(client_addr.ss_family, &s->sin_addr, ipstr, sizeof ipstr);
      logger.info() << "Incoming connection from'" << ipstr << "'..." << std::endl;
    }

    util::Socket sock;
    sock.set_fd(client_sock_fd);

    std::thread t(client_worker, std::move(sock));
    t.detach();
  }
}

int main() {
  logger = util::Logger("node");
  std::string discovery_ip = "discovery";

  std::cout << "Greetings, raft node speaking!" << std::endl;

  // Environment variables
  PORT_STR = util::getenv("NODE_PORT");
  DISCOVERY_PORT_STR = util::getenv("DISCOVERY_PORT");

  {
    // Figure out node state
    proto::NodeOnboarding msg;
    std::ifstream fin(STATE_FILE);
    if (fin.good()) {
      logger.info() << "Recovering state..." << std::endl;
      msg.ParseFromIstream(&fin);
    } else {
      // Contact discovery service
      logger.info() << "Contacting discovery service..." << std::endl;

      util::Socket sock;
      sock.connect(discovery_ip, DISCOVERY_PORT_STR);

      util::MessageReader<proto::NodeOnboarding> reader(sock);
      // util::MessageWriter<proto::NodeOnboarding> writer(sock);

      proto::NodeOnboarding onboarding_message;
      msg = reader.read();

      {
        std::ofstream fout(STATE_FILE);
        msg.SerializeToOstream(&fout);
      }
    }

    // Apply node state
    {
      std::lock_guard<std::mutex> g(state_mx);
      raft_id = msg.id();
    }

    logger.info() << "raft_id=" << raft_id << std::endl;
    for (int i = 0; i < msg.nodes_size(); i++) {
      node_IPs.push_back(msg.nodes(i));
      logger.info() << "node_IPs[" << i << "]=" << msg.nodes(i) << std::endl;
    }
  }

  // Launch threads
  std::thread raft_state_thread(raft_state_worker);
  std::thread client_listener_thread(client_listener_worker);

  client_listener_thread.join();
  raft_state_thread.join();
}
