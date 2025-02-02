// Raft node

// C includes
#include <arpa/inet.h>
#include <csignal>
#include <cstdlib>
#include <netdb.h>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/socket.h>
#include <sys/types.h>

// CPP includes
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <thread>
#include <set>

// Our includes
#include "proto.gen/cpp/main.pb.h"
#include "util.hpp"
#include "helper_functions.hpp"

using namespace std::chrono_literals;
using util::i32;
using util::logger;
using util::u32;

thread_local int err;
const int BACKLOG = 10;

using unif = std::uniform_int_distribution<std::mt19937::result_type>;

// Environment variables
std::string NODE_PORT_STR;
std::string API_PORT_STR;
std::string DISCOVERY_PORT_STR;
std::string DISCOVERY_IP = "discovery"; // TODO env var
std::string URL_STORAGE = "/data/helper_urls.txt";
u32 HEARTBEAT_TIMEOUT_MS;
u32 ELECTION_TIMEOUT_MIN_MS;
u32 ELECTION_TIMEOUT_MAX_MS;

// Random numbers
thread_local std::random_device dev;
thread_local std::mt19937 rng(dev());

// Raft state
enum Role
{
  Follower,
  Leader,
  Candiate,
};

struct CompareByAckNo {
    bool operator()(const std::pair<u32, i32>& a, 
                    const std::pair<u32, i32>& b) const {
        if(a.second != b.second) {
            return a.second < b.second;
        } else {
            return a.first < b.first;
        }
    }
};

// Commands
const char *GET = "get";
const char *SET = "set";

std::recursive_mutex state_mx; // use reentrant lock to not cause deadlock
std::condition_variable_any state_cv; // use any to be compatible with reentrant lock

u32 raft_term = 0;
auto raft_role = Role::Follower;
u32 raft_leader_id = 0;
const u32 raft_nodes_no = 5;

// LogEntry
struct LogEntry
{
  u32 term;
  std::string command;
};

// Log
std::vector<LogEntry> my_log;
std::mutex my_log_mx;
std::condition_variable my_log_cv; // notifiy()ed, when log is updated, only for leader

i32 append_log_entry(const std::string &command, const std::string &url)
{ // Create entry as a leader
  LogEntry log_entry;
  i32 index;
  {
    std::lock_guard<std::mutex> g(my_log_mx);
    {
      std::lock_guard<std::recursive_mutex> g(state_mx);
      log_entry.term = raft_term;
    }
    log_entry.command = url + " " + generate_short_url();
    my_log.push_back(log_entry);
    index = my_log.size() - 1;
    my_log_cv.notify_all();
  }
  logger.info() << "Appended log entry: " << index << " " << log_entry.term << " " << log_entry.command << std::endl;
  return index;
}

// Discovery service
namespace discovery
{
  const std::string ID_PATH = "/data/raft-id";

  // Node id
  u32 node_id = 0;
  std::mutex node_id_mx;
  std::condition_variable node_id_cv;

  // Node ips
  std::mutex node_ips_mx;
  std::map<u32, std::string> node_ips;

  void worker()
  {
    // Connect to discovery service
    logger.info() << "Connecting to discovery..." << std::endl;

    util::Socket sock;
    sock.connect(DISCOVERY_IP, DISCOVERY_PORT_STR);

    util::MessageWriter<proto::DiscoveryReq> writer(sock);
    util::MessageReader<proto::DiscoveryResp> reader(sock);

    {
      std::lock_guard g(node_id_mx);

      // Recover id from file
      {
        std::ifstream fin(ID_PATH);
        proto::NodeRegisterResp node_register;
        if (fin.good())
        {
          logger.info() << "Recovering id..." << std::endl;
          node_register.ParseFromIstream(&fin);
          node_id = node_register.id();
        }
      }

      // Register + ask for id if necessary
      {
        logger.info() << "Registering with discovery..." << std::endl;

        proto::DiscoveryReq msg_req;
        {
          auto node_register = msg_req.mutable_node_register();
          node_register->set_id(node_id);
        }
        writer.write(msg_req);

        proto::DiscoveryResp msg_resp = reader.read();
        switch (msg_resp.Content_case())
        {
        case proto::DiscoveryResp::kNodeRegister:
        {
          // do nothing
        }
        break;
        default:
        {
          throw std::runtime_error(std::string("Unexpected message type"));
        }
        break;
        }

        auto node_register = msg_resp.mutable_node_register();
        node_id = node_register->id();

        // Save id to file
        {
          std::ofstream fout(ID_PATH);
          node_register->SerializeToOstream(&fout);
        }
      }

      node_id_cv.notify_all();
    }

    // Subscribe to discovery
    {
      logger.info() << "Subscribing to discovery..." << std::endl;

      proto::DiscoveryReq msg_req;
      msg_req.mutable_node_subscribe();
      writer.write(msg_req);
    }

    // Listen to node updates
    while (true)
    {
      proto::DiscoveryResp msg_resp = reader.read();
      switch (msg_resp.Content_case())
      {
      case proto::DiscoveryResp::kNodeSubscribe:
      {
        // do nothing
      }
      break;
      default:
      {
        continue;
      }
      break;
      }

      auto node_subscribe = msg_resp.node_subscribe();

      // Update node_ips
      {
        std::lock_guard<std::mutex> g(node_ips_mx);
        node_ips.clear();
        for (const auto &node : node_subscribe.nodes())
        {
          node_ips[node.id()] = node.ip();
        }
      }
    }
  }
}

// Vote casting
std::mutex raft_voted_mx;
bool raft_voted = false;

// Returns true if the vote was successful, and false otherwise.
bool try_cast_vote_for_term()
{
  std::lock_guard<std::mutex> g(raft_voted_mx);
  if (raft_voted)
  {
    return false;
  }
  raft_voted = true;
  return true;
}

enum class TermStatus
{
  ImBehind,
  ImSynced,
  ImAhead,
};

TermStatus update_term(u32 term)
{
  std::lock_guard<std::recursive_mutex> g(state_mx);
  if (raft_term > term)
  {
    return TermStatus::ImAhead;
  }
  else if (raft_term < term)
  {
    {
      std::lock_guard<std::mutex> g(raft_voted_mx);
      raft_voted = false;
    }
    raft_leader_id = 0;
    {
      std::lock_guard<std::recursive_mutex> g(state_mx);
      raft_term = term;
    }
    state_cv.notify_all();
    return TermStatus::ImBehind;
  }
  else
  {
    return TermStatus::ImSynced;
  }
}

void request_vote_worker(
  u32 node_id,
  u32 my_raft_term,
  u32 &votes,
  std::mutex &votes_mx
) {
  try {
    // Get IP of node
    std::string node_ip;
    {
      std::lock_guard g(discovery::node_ips_mx);
      node_ip = discovery::node_ips[node_id];
    }
  
    // Connect to node
    util::Socket sock;
    sock.connect(node_ip, NODE_PORT_STR);

    util::MessageWriter<proto::MessageIn> writer(sock);
    util::MessageReader<proto::MessageOut> reader(sock);

    // Ask node for vote
    {
      logger.info() << "Asking for vote from " << node_id << std::endl;
      auto msg = proto::MessageIn();
      {
        auto request_vote = msg.mutable_request_vote();
        request_vote->set_candidate_id(discovery::node_id);
        request_vote->set_term(my_raft_term);
      }
      writer.write(msg);
    }

    // Wait for response from node
    {
      logger.info() << "Waiting for response from " << node_id << "..." << std::endl;
      auto msg = reader.read();
      switch (msg.Content_case())
      {
        case proto::MessageOut::kRequestVote: {
          logger.info() << "Response from " << node_id << ": " << msg.request_vote().vote_granted() << std::endl;

          update_term(msg.request_vote().term());

          if (my_raft_term < msg.request_vote().term())
          { // I must have the highest term to be able to become a leader
            return;
          }

          if (!msg.request_vote().vote_granted())
          { // No vote ;_;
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
  } catch (const util::SocketException &ex) {
    logger.error() << "SocketException: "  << ex.what() << std::endl;
  }
}

// ACKs supervisor
std::condition_variable acks_cv;
std::mutex acks_mx;
std::set<std::pair<u32, i32>, CompareByAckNo> nodes_acks_set;
std::map<u32, i32> nodes_acks_map;

std::mutex raft_commit_index_mx;
std::condition_variable raft_commit_index_cv;
i32 raft_commit_index = 0;

void update_raft_commit_index(i32 value)
{
  std::lock_guard<std::mutex> g(raft_commit_index_mx);
  raft_commit_index = value;
  raft_commit_index_cv.notify_all();
}

// Supervise ACKs from followers, and update raft_commit_index accordingly, once
// enough nodes have issued an ACK.
void acks_supervisor_worker(
  u32 my_raft_term
)
{
  i32 raft_commit_index_local;
  {
    std::lock_guard<std::mutex> g(raft_commit_index_mx);
    raft_commit_index_local = raft_commit_index;
  }

  while (true)
  {
    u32 majority = 0;
    {
      std::lock_guard<std::mutex> g(discovery::node_ips_mx);
      u32 number_of_nodes = discovery::node_ips.size();
      majority = number_of_nodes / 2 + 1;
    }

    {
      // TODO: This CV needs to be able to quit, in case the raft term is off.
      std::unique_lock<std::mutex> g(acks_mx);
      acks_cv.wait(
        g, 
        [&]() {
          auto it = nodes_acks_set.begin();
          std::advance(it, majority - 1);
          return it->second > raft_commit_index_local;
        }
      );
      
      auto it = nodes_acks_set.begin();
      std::advance(it, majority - 1);
      raft_commit_index_local = it->second;
    }

    { // Check if the term has changed, and this worker is no longer necessary
      std::lock_guard<std::recursive_mutex> g(state_mx);
      if (raft_term != my_raft_term)
      {
        return;
      }
    }

    logger.info() << "Received enough acks for " << raft_commit_index_local << " index."<< std::endl;

    update_raft_commit_index(raft_commit_index_local);
  }
}

// Writes committed entries to persistent storage.
void committer_worker()
{
  // TODO: Need to restore this somehow, from somewhere, in case we crash...
  i32 raft_commit_index_local = 0;

  while (true)
  {
    // Commit to state machine
    // Write to URL_STORAGE
    i32 new_raft_commit_index_local = 0;
    {
      std::unique_lock<std::mutex> g(raft_commit_index_mx);
      raft_commit_index_cv.wait(g, [&](){ return raft_commit_index_local < raft_commit_index; });
      new_raft_commit_index_local = raft_commit_index;
    }
    
    {
      std::ofstream fout(URL_STORAGE, std::ios::app);
      while (raft_commit_index_local < new_raft_commit_index_local)
      {
        LogEntry log_entry;
        {
          std::lock_guard<std::mutex> g(my_log_mx);
          log_entry = my_log[raft_commit_index_local];
        }

        fout << log_entry.command << std::endl;
        fout.flush();

        raft_commit_index_local += 1;
      }
    }
    logger.info() << "Committed to state machine" << std::endl;
  }
}

// This worker is responsible for:
// - Reassuring the follower that leader is alive.
// - Keeping the follower's log in sync with leader's.
void leader_heartbeat_worker(
    u32 node_id,
    u32 my_raft_term)
{
  std::string node_ip;

  util::Socket sock;
  util::MessageWriter<proto::MessageIn> writer(sock);
  util::MessageReader<proto::MessageOut> reader(sock);

  auto heartbeat_timeout = std::chrono::milliseconds(HEARTBEAT_TIMEOUT_MS);

  i32 follower_log_index = 0;
  {
    std::lock_guard<std::mutex> g(my_log_mx);
    follower_log_index = my_log.size();
  }

  while (true)
  {
    proto::MessageIn msg_in;
    auto append_entries_in = msg_in.mutable_append_entries();
    append_entries_in->set_leader_id(discovery::node_id);
    append_entries_in->set_term(my_raft_term);
    append_entries_in->set_prev_log_index(follower_log_index-1);
    
    // Wait for either:
    // - heartbeat timeout to run out, or
    // - follower's log to become out of sync
    {
      std::unique_lock<std::mutex> g(my_log_mx);
      my_log_cv.wait_for(g, heartbeat_timeout, [&]()
                            { return follower_log_index < ((i32)my_log.size()); });

      if (follower_log_index-1 < 0)
      {
        append_entries_in->set_prev_log_term(0);
      }
      else
      {
        append_entries_in->set_prev_log_term(my_log[follower_log_index-1].term);
      }

      if (follower_log_index < ((i32)my_log.size()))
      { // Follower's log is *out of sync*, send actual entries.
        auto entry = append_entries_in->add_entries();
        entry->set_command(my_log[follower_log_index].command);
        entry->set_term(my_log[follower_log_index].term);
      }
      else
      { // Follower's log is *in sync*, send heartbeat.
        // do nothing
      }
    }

    { // Update commit_index
      std::lock_guard<std::mutex> g(raft_commit_index_mx);
      append_entries_in->set_leader_commit_index(raft_commit_index);
    }

    { // Check if the term has changed, and this worker is no longer necessary
      std::lock_guard<std::recursive_mutex> g(state_mx);
      if (raft_term != my_raft_term)
      {
        return;
      }
    }

    try
    {
      { // Update node_ip
        std::lock_guard g(discovery::node_ips_mx);
        if (discovery::node_ips[node_id] != node_ip)
        {
          logger.debug() << "Node IP updated for " << node_id << std::endl;
          node_ip = discovery::node_ips[node_id];
          sock.close();
        }
      }

      if (!sock.opened())
      { // Ensure socket is opened
        sock.connect(node_ip, NODE_PORT_STR);
      }

      // Send the request
      writer.write(msg_in);

      // Wait for response
      proto::MessageOut msg_out = reader.read();
      auto append_entries_out = msg_out.append_entries();

      if (update_term(append_entries_out.term()) == TermStatus::ImBehind)
      { // Can't be leader if my term is behind
        return;
      }

      logger.info() << "AppendEntries.success=" << append_entries_out.success() << std::endl;
      if (!append_entries_out.success())
      {
        follower_log_index -= 1;
        if (follower_log_index < 0)
        { // Just in case...
          follower_log_index = 0;
          logger.error() << "Follower log index fell below 0" << std::endl;
        }
      }
      else
      {
        follower_log_index += append_entries_in->entries_size();
        {
          std::lock_guard<std::mutex> g(acks_mx);
          nodes_acks_set.erase({node_id, nodes_acks_map[node_id]});
          nodes_acks_map[node_id] = follower_log_index;
          nodes_acks_set.insert({node_id, nodes_acks_map[node_id]});
          acks_cv.notify_all();
        } 
      }
    }
    catch (const util::SocketException &ex)
    {
      logger.info() << "SocketException: " << ex.what() << std::endl;
    }
  }
}

// Raft state worker
std::mutex received_update_mx;
std::condition_variable received_update_cv;
bool received_update = false;

void raft_state_worker()
{
  u32 my_raft_term;
  {
    std::lock_guard<std::recursive_mutex> g(state_mx);
    my_raft_term = raft_term;
  }

  while (true)
  {
    switch (raft_role)
    {
    case Role::Leader:
    {
      { // Spawn ACK supervisor
        std::thread t(acks_supervisor_worker, my_raft_term);
        t.detach();
      }
      
      { // Spawn heartbeat threads
        std::lock_guard<std::mutex> g(discovery::node_ips_mx);
        for (const auto &pair : discovery::node_ips)
        {
          if (pair.first == discovery::node_id)
          {
            continue;
          }

          std::thread t(leader_heartbeat_worker, pair.first, my_raft_term);
          t.detach();
        }
      }

      // Wait for us to be demoted from leader
      {
        std::unique_lock<std::recursive_mutex> g(state_mx);
        state_cv.wait(g, [&]()
                      { return raft_term != my_raft_term; });
        my_raft_term = raft_term;
        raft_role = Role::Follower;
      }
    } break;
    case Role::Follower:
    {
      auto election_timeout = std::chrono::milliseconds(unif(ELECTION_TIMEOUT_MIN_MS, ELECTION_TIMEOUT_MAX_MS)(rng));
      logger.info() << "Following, election_timeout=" << election_timeout.count() << "ms" << std::endl;

      // Wait for election timeout to run out
      while (true)
      {
        std::unique_lock<std::mutex> g(received_update_mx);
        received_update_cv.wait_for(g, election_timeout, []()
                                    { return received_update; });
        if (!received_update)
        {
          break;
        }
        received_update = false;
      }

      logger.info() << "Leader is unresponsive, time for an election!" << std::endl;
      {
        std::lock_guard<std::recursive_mutex> g(state_mx);
        my_raft_term = raft_term;
      }
      my_raft_term += 1;
      update_term(my_raft_term);

      {
        std::lock_guard<std::recursive_mutex> g(state_mx);
        raft_role = Role::Candiate;
      }
    } break;
    case Role::Candiate:
    {
      // Carry out election

      // Vote for myself
      bool success = false;
      u32 votes = 0;
      if (!try_cast_vote_for_term())
      {
        goto done;
      }

      { // Ask everyone to vote for me
        std::mutex votes_mx;
        votes += 1;

        // TODO: Spawn thread owning votes_mx and joining all sub-threads.
        std::vector<std::thread> threads;

        {
          std::lock_guard<std::mutex> g(discovery::node_ips_mx);
          for (const auto &pair : discovery::node_ips)
          {
            if (pair.first == discovery::node_id)
            { // Don't ask myself to vote for myself
              continue;
            }

            std::thread t(
                request_vote_worker,
                pair.first,
                my_raft_term,
                std::ref(votes),
                std::ref(votes_mx));
            threads.push_back(std::move(t));
          }
        }

        for (auto &t : threads)
        {
          t.join();
        }
      }

      // Check if I won the vote
      if (votes >= raft_nodes_no/2 + 1)
      {
        logger.info() << "I won the vote!" << std::endl;
        success = true;
      }

      done: {
        std::unique_lock<std::recursive_mutex> g(state_mx);
        if (success)
        {
          raft_role = Role::Leader;
          raft_leader_id = discovery::node_id;

          for (const auto &pair : discovery::node_ips)
          {
            nodes_acks_map[pair.first] = 0;
            nodes_acks_set.insert({pair.first, 0});
          }
        }
        else
        {
          raft_role = Role::Follower;
        }
        state_cv.notify_all();
      }
    } break;
    }
  }
}

void handle_heartbeat(proto::MessageIn msg_in)
{
  // If we got an AppendEntries, make sure our leader_id is the same as the one
  // in the AppendEntries.
  switch (msg_in.Content_case())
  {
    case proto::MessageIn::kAppendEntries: {
      auto append_entries = msg_in.append_entries();
      {
        std::unique_lock<std::recursive_mutex> g(state_mx);
        raft_leader_id = append_entries.leader_id();
      }
    } break;
    default: {
      // do nothing
    } break;
  }
  
  // Notify heartbeat monitoring threads, that a new heartbeat has occurred.
  {
    std::lock_guard<std::mutex> g(received_update_mx);
    received_update = true;
    received_update_cv.notify_all();
  }

  // logger.info() << "Received update" << std::endl;
}

void client_worker(util::Socket sock)
{
  try
  {
    util::MessageReader<proto::MessageIn> reader(sock);
    util::MessageWriter<proto::MessageOut> writer(sock);

    while (true)
    { // Read messages
      proto::MessageIn msg_in = reader.read();
      switch (msg_in.Content_case())
      {
      case proto::MessageIn::ContentCase::kRequestVote:
      { // Handle vote requests
        auto request_vote_in = msg_in.request_vote();

        // TODO: Add other checks for vote?

        proto::MessageOut msg_out;
        auto request_vote_out = msg_out.mutable_request_vote();
        if (update_term(request_vote_in.term()) == TermStatus::ImAhead)
        {
          request_vote_out->set_vote_granted(false);
        }
        else
        {
          handle_heartbeat(msg_in);
          bool vote_granted = try_cast_vote_for_term();
          request_vote_out->set_vote_granted(vote_granted);
        }

        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          request_vote_out->set_term(raft_term);
        }

        logger.info() << "vote=" << request_vote_out->vote_granted() << " for id=" << request_vote_in.candidate_id() << std::endl;

        writer.write(msg_out);
      } break;
      case proto::MessageIn::ContentCase::kAppendEntries:
      { // Handle append entries
        auto append_entries_in = msg_in.append_entries();
        logger.info() << "Received log entries" << std::endl;

        proto::MessageOut msg_out;
        auto append_entries_out = msg_out.mutable_append_entries();

        bool success = false;
        if (update_term(append_entries_in.term()) == TermStatus::ImAhead)
        {
          goto done;
        }

        { // For everything in this block, we can act knowing that the
          // node who sent us this AppendEntries is the actual leader.
          handle_heartbeat(msg_in);

          update_raft_commit_index(append_entries_in.leader_commit_index());

          { // Log stuff

            // Check my log matches leader's
            std::unique_lock<std::mutex> g(my_log_mx);
            if (((i32)my_log.size()) <= append_entries_in.prev_log_index())
            { // Log is too short, request log fix
              logger.info() << "My log is shorter than leader's." << std::endl;
              goto done;
            }

            if (append_entries_in.prev_log_index() != -1)
            { // Only try to look at prev_log if it's supposed to exist
              LogEntry &prev_log = my_log[append_entries_in.prev_log_index()];
              if (prev_log.term != append_entries_in.prev_log_term())
              { // Differing terms between mine and leader's prev_log
                logger.info() << "Mine and leader's previous log's terms don't match.." << std::endl;
                goto done;
              }
            }

            // All good!

            // Make my log consistent with leader's

            // Pop log entries up to prev_log_index
            while (((i32)my_log.size()) > append_entries_in.prev_log_index()+1)
            {
              logger.info() << "Popped log entry: " << my_log.back().command << std::endl;
              my_log.pop_back();
            }

            // Append new entries to log
            for (const auto &proto_entry : append_entries_in.entries())
            {
              LogEntry log_entry;
              log_entry.term = proto_entry.term();
              log_entry.command = proto_entry.command();

              my_log.push_back(log_entry);
              logger.info() << "Appended log entry: " << log_entry.command << std::endl;
            }

            logger.info() << "my_log.size()=" << my_log.size() << std::endl;

            // NOTE: No need to my_log_cv.notify_all() here.
          }
          success = true;
        }

        done:

        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          append_entries_out->set_term(raft_term);
        }

        append_entries_out->set_success(success);

        writer.write(msg_out);
      } break;
      default:
      {
        logger.error() << "Unexpected message type: " << msg_in.Content_case() << std::endl;
      } break;
      }
    }
  }
  catch (const util::SocketException &ex)
  {
    logger.error() << "SocketException: " << ex.what() << std::endl;
  }
}

void client_listener_worker()
{ // Listen on socket
  logger.info() << "Setting up raft socket..." << std::endl;

  // getaddrinfo
  addrinfo hints, *res;

  std::memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  util::getaddrinfo("0.0.0.0", NODE_PORT_STR.c_str(), &hints, &res);

  // Socket setup
  int server_sock_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if (bind(server_sock_fd, res->ai_addr, res->ai_addrlen) != 0)
  {
    throw std::runtime_error(std::string("bind: ") + strerror(errno));
  }

  // Don't reserve the address
  {
    int yes = 1;
    if (setsockopt(server_sock_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) != 0)
    {
      throw std::runtime_error(std::string("setsockopt: ") + strerror(errno));
    }
  }

  listen(server_sock_fd, BACKLOG);

  // Listen for connections loop
  while (true)
  {
    // logger.info() << "Waiting for connection..." << std::endl;
    sockaddr_storage client_addr;
    socklen_t client_addr_size = sizeof client_addr;
    int client_sock_fd = accept(server_sock_fd, (sockaddr *)&client_addr, &client_addr_size);

    { // Convert IP to string
      char ipstr[INET_ADDRSTRLEN + 1];
      sockaddr_in *s = (sockaddr_in *)&client_addr;
      inet_ntop(client_addr.ss_family, &s->sin_addr, ipstr, sizeof ipstr);
      logger.info() << "Incoming Raft connection from '" << ipstr << "'..." << std::endl;
    }

    util::Socket sock;
    sock.set_fd(client_sock_fd);

    // Handle connection in separate thread
    std::thread t(client_worker, std::move(sock));
    t.detach();
  }
}

void api_worker(util::Socket sock)
{ // Handle API requests
  try
  {
    util::MessageReader<proto::ClientRequest> reader(sock);
    util::MessageWriter<proto::ClientResponse> writer(sock);
    while (true)
    {
      proto::ClientRequest msg_in = reader.read();
      if (msg_in.command() == GET)
      { // Handle get request
        logger.info() << "Received get request for '" << msg_in.url() << "', handling it :)" << std::endl;
        bool found = false;
        std::string result = get_short_url(msg_in.url(), URL_STORAGE);
        found = !result.empty();
        proto::ClientResponse msg_out;
        if (found)
        {
          msg_out.set_success(true);
          msg_out.set_result(result);
        }
        else
        {
          msg_out.set_success(false);
          msg_out.set_error("URL not found");
        }
        writer.write(msg_out);
      }
      else if (msg_in.command() == SET)
      { // Handle set request
        i32 log_entry_no;
        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          {
            if (raft_role != Role::Leader)
            { // Not a leader, reject request
              logger.info() << "I'm not a leader, can't process this request :(" << std::endl;
              proto::ClientResponse msg_out;
              msg_out.set_success(false);
              msg_out.set_error("Not a leader");
              writer.write(msg_out);
            }
            else
            { // Leader, append to log and notify heartbeat worker
              logger.info() << "Leader here, processing request" << std::endl;
              // append to my log
              log_entry_no = append_log_entry(msg_in.command(), msg_in.url());
              {
                std::lock_guard<std::mutex> g(acks_mx);
                nodes_acks_set.erase({discovery::node_id, nodes_acks_map[discovery::node_id]});
                nodes_acks_map[discovery::node_id] = log_entry_no;
                nodes_acks_set.insert({discovery::node_id, log_entry_no});
              }
            }
          }
        }

        // wait for commit
        {
          std::unique_lock<std::mutex> g(raft_commit_index_mx);
          raft_commit_index_cv.wait(g, [&]()
                          { return raft_commit_index >= log_entry_no; });
        }

        logger.info() << "Request committed" << std::endl;
        proto::ClientResponse msg_out;
        msg_out.set_success(true);
        msg_out.set_result("URL set");
        writer.write(msg_out);

        // if (!result)
        // {
        //   msg_out.set_error("Quorum not achieved");
        // }
        // writer.write(msg_out);
      }
      else
      {
        logger.error() << "Unknown command: " << msg_in.command() << std::endl;
        // send error message back to client
        proto::ClientResponse msg_out;
        msg_out.set_error("Unknown command");
        msg_out.set_success(false);
        writer.write(msg_out);
      }
    }
  }
  catch (const util::SocketException &ex)
  {
    logger.error() << "SocketException: " << ex.what() << std::endl;
  }
}

void api_listener_worker()
{ // Listen on socket
  logger.info() << "Setting up API..." << std::endl;

  // getaddrinfo
  addrinfo hints, *res;

  std::memset(&hints, 0, sizeof hints);
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_PASSIVE;

  util::getaddrinfo("0.0.0.0", API_PORT_STR.c_str(), &hints, &res);

  // socket setup
  int server_sock_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if (bind(server_sock_fd, res->ai_addr, res->ai_addrlen) != 0)
  {
    throw std::runtime_error(std::string("bind: ") + strerror(errno));
  }

  // don't reserve the address
  {
    int yes = 1;
    if (setsockopt(server_sock_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) != 0)
    {
      throw std::runtime_error(std::string("setsockopt: ") + strerror(errno));
    }
  }

  listen(server_sock_fd, BACKLOG);

  // Listen for connections loop
  while (true)
  {
    // logger.info() << "Waiting for connection..." << std::endl;
    sockaddr_storage client_addr;
    socklen_t client_addr_size = sizeof client_addr;
    int client_sock_fd = accept(server_sock_fd, (sockaddr *)&client_addr, &client_addr_size);

    { // Convert IP to string
      char ipstr[INET_ADDRSTRLEN + 1];
      sockaddr_in *s = (sockaddr_in *)&client_addr;
      inet_ntop(client_addr.ss_family, &s->sin_addr, ipstr, sizeof ipstr);
      logger.info() << "Incoming API connection from '" << ipstr << "'..." << std::endl;
    }

    util::Socket sock;
    sock.set_fd(client_sock_fd);

    // handle connection in separate thread
    std::thread t(api_worker, std::move(sock));
    t.detach();
  }
}

int main()
{
  // Pls kernel don't kill us on socket disconnect >:(, kthx!
  std::signal(SIGPIPE, SIG_IGN);

  logger = util::Logger("node");

  std::cout << "Greetings, raft node speaking!" << std::endl;

  // Environment variables
  NODE_PORT_STR = util::getenv("NODE_PORT");
  API_PORT_STR = util::getenv("API_PORT");
  DISCOVERY_PORT_STR = util::getenv("DISCOVERY_PORT");

  HEARTBEAT_TIMEOUT_MS = std::stoi(util::getenv("HEARTBEAT_TIMEOUT_MS"));
  ELECTION_TIMEOUT_MIN_MS = std::stoi(util::getenv("ELECTION_TIMEOUT_MIN_MS"));
  ELECTION_TIMEOUT_MAX_MS = std::stoi(util::getenv("ELECTION_TIMEOUT_MAX_MS"));

  // Launch discovery thread
  std::thread discovery_worker_thread(discovery::worker);

  // Wait for us to be assigned a node_id
  logger.info() << "Waiting for node_id..." << std::endl;
  {
    std::unique_lock<std::mutex> g(discovery::node_id_mx);
    discovery::node_id_cv.wait(g, []()
                               { return discovery::node_id != 0; });
  }

  // PLS don't cause threading issues -_-
  logger = util::Logger("node-" + std::to_string(discovery::node_id));

  // TODO: Create url_storage.txt file if it doesn't exist

  // Launch more threads
  std::thread raft_state_thread(raft_state_worker);
  std::thread client_listener_thread(client_listener_worker);
  std::thread committer_thread(committer_worker);
  std::thread api_listener_thread(api_listener_worker);

  api_listener_thread.join();
  client_listener_thread.join();
  committer_thread.join();
  raft_state_thread.join();

  discovery_worker_thread.join();
}
