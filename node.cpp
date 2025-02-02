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

// LogEntry
struct LogEntry
{
  uint32_t index;
  uint32_t term;
  std::string command;
};

struct CompareByAckNo {
    bool operator()(const std::pair<uint32_t, uint32_t>& a, 
                    const std::pair<uint32_t, uint32_t>& b) const {
        if(a.second != b.second) {
            return a.second < b.second;
        } else {
            return a.first < b.first;
        }
    }
};

// Log
std::vector<LogEntry> my_log;

// Mutex for log
std::mutex log_mx;

// Commands
const char *GET = "get";
const char *SET = "set";

std::recursive_mutex state_mx; // use reentrant lock to not cause deadlock
std::mutex raft_comm_mx;
std::condition_variable_any state_cv; // use any to be compatible with reentrant lock
std::condition_variable acks_cv;
std::condition_variable commit_cv; // let the user know request has been commited
std::condition_variable log_entry_cv;
std::mutex log_entry_mx;
std::mutex acks_mx;
u32 raft_term = 0;
auto raft_role = Role::Follower;
u32 raft_leader_id = 0;
u32 raft_commit_index = 0;
std::set<std::pair<u32, u32>, CompareByAckNo> nodes_acks_set;
std::map<u32, u32> nodes_acks_map;
const u32 raft_nodes_no = 5;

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

// Returns true if the term is valid (i.e. >= our term), and false otherwise.
bool update_message_term(u32 term)
{
  std::lock_guard<std::recursive_mutex> g(state_mx);
  if (term < raft_term)
  {
    return false;
  }
  if (term > raft_term)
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
  }
  return true;
}

u32 append_log_entry(const std::string &command, const std::string &url)
{ // Create entry as a leader
  LogEntry log_entry;
  {
    std::lock_guard<std::mutex> g(log_mx);
    log_entry.index = my_log.size() + 1;
    {
      std::lock_guard<std::recursive_mutex> g(state_mx);
      log_entry.term = raft_term;
    }
    log_entry.command = url + " " + generate_short_url();
    my_log.push_back(log_entry);
  }
  logger.info() << "Appended log entry: " << log_entry.index << " " << log_entry.term << " " << log_entry.command << std::endl;

  return log_entry.index;
}

LogEntry get_log_entry(uint32_t index)
{
  std::lock_guard<std::mutex> g(log_mx);
  return my_log.at(index - 1); // Assuming index is 1-based
}

uint32_t get_prev_log_index()
{
  {
    std::lock_guard<std::mutex> g(log_mx);
    if (my_log.empty() || my_log.size() == 1)
    {
      return 0;
    }
    else
    {
      return my_log.size() - 1;
    }
  }
}

uint32_t get_prev_log_term()
{
  {
    std::lock_guard<std::mutex> g(log_mx);
    if (my_log.empty() || my_log.size() == 1)
    {
      return 0;
    }
    else
    {
      return my_log.at(my_log.size() - 1).term;
    }
  }
}

void broadcast_message(
    u32 node_id,
    u32 &responses,
    std::mutex &responses_mx,
    proto::MessageIn::ContentCase msg_type)
{
  try
  {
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

    logger.info() << "Asking for response from " << node_id << std::endl;
    auto msg = proto::MessageIn();

    switch (msg_type)
    {

    case proto::MessageIn::ContentCase::kRequestVote:
    {   // Broadcast part of election, ask for votes
      { // prep message for vote
        auto request_vote = msg.mutable_request_vote();
        request_vote->set_candidate_id(discovery::node_id);
        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          request_vote->set_term(raft_term);
        }
      }
    }
    break;
    default:
    { // not yet handled
      return;
    }
    break;
    }

    // Send vote request or append entries to node
    writer.write(msg);
    // Wait for response from node
    logger.info() << "Waiting for response from " << node_id << "..." << std::endl;
    auto msg_in = reader.read();
    switch (msg_in.Content_case())
    {
    case proto::MessageOut::ContentCase::kRequestVote:
    { // Response to vote request
      logger.info() << "Response from " << node_id << ": " << msg_in.request_vote().vote_granted() << std::endl;
      // TODO: update raft_term based on msg_in
      if (!msg_in.request_vote().vote_granted())
      {
        if (!update_message_term(msg_in.request_vote().term()))
        { // fall back to follower
          return;
        }
        // if vote not granted, ignore
        return;
      }
      else
      { // vote granted
        std::lock_guard<std::mutex> g(responses_mx);
        responses += 1;
      }
    }
    break;
    default:
    {
      logger.error() << "Unexpected message type: " << msg_in.Content_case() << std::endl;
      return;
    }
    }
  }
  catch (const util::SocketException &ex)
  {
    logger.error() << "SocketException: " << ex.what() << std::endl;
  }
}

bool new_log_entry = false;

void commit_listener_worker()
{
  int raft_commit_index_local;
  {
    std::lock_guard<std::mutex> g(raft_comm_mx);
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
      std::unique_lock<std::mutex> g(acks_mx);
      acks_cv.wait(
        g, 
        [&]() {
          auto it = nodes_acks_set.begin();
          std::advance(it, majority - 1);
          return it->second > raft_commit_index_local; });
      
      auto it = nodes_acks_set.begin();
      std::advance(it, majority - 1);
      raft_commit_index_local = it->second;
    }

    logger.info() << "Received enough acks for " << raft_commit_index << " index."<< std::endl;

    {
      std::lock_guard<std::mutex> g(raft_comm_mx);
      raft_commit_index = raft_commit_index_local;
    }
   
    // Commit to state machine
    // Write to URL_STORAGE
    std::ofstream fout(URL_STORAGE, std::ios::app);
    fout << get_log_entry(raft_commit_index_local).command << std::endl;
    logger.info() << "Committed to state machine" << std::endl;
    commit_cv.notify_all();
  }
}

void leader_heartbeat_worker(
    u32 node_id,
    u32 my_raft_term)
{
  std::string node_ip;

  util::Socket sock;
  util::MessageWriter<proto::MessageIn> writer(sock);
  util::MessageReader<proto::MessageOut> reader(sock);

  auto timeout = std::chrono::milliseconds(5);
  proto::MessageIn msg;

  auto append_entries = msg.mutable_append_entries();
  auto saved_commit_index = 0;
  append_entries->set_leader_id(discovery::node_id);
  append_entries->set_term(my_raft_term);
  append_entries->set_prev_log_index(get_prev_log_index());
  append_entries->set_prev_log_term(get_prev_log_term());
  // Initialize the commit index
  {
    std::lock_guard<std::mutex> g(raft_comm_mx);
    append_entries->set_leader_commit_index(raft_commit_index);
  }

  while (true)
  {
    {
      std::unique_lock<std::mutex> g(log_entry_mx);
      log_entry_cv.wait_for(g, timeout, []()
                            { return new_log_entry; });
    }
    if (new_log_entry)
    { // If new log entry, add it to heartbeat message
      append_entries->set_prev_log_index(get_prev_log_index());
      append_entries->set_prev_log_term(get_prev_log_term());
      {
        std::lock_guard<std::mutex> g(raft_comm_mx);
        append_entries->set_leader_commit_index(raft_commit_index);
        saved_commit_index = append_entries->leader_commit_index();
      }
      auto *entry = append_entries->add_entries();
      entry->set_index(get_prev_log_index() + 1);
      entry->set_term(get_log_entry(get_prev_log_index() + 1).term);
      entry->set_command(get_log_entry(get_prev_log_index() + 1).command);
      {
        std::lock_guard<std::mutex> g(log_entry_mx);
        new_log_entry = false;
      }
    } else {
      append_entries->clear_entries();
    }

    // auto timeout = std::chrono::milliseconds(100);
    // std::this_thread::sleep_for(timeout);
    // Check if the term has changed, and this worker is no longer necessary
    {
      std::lock_guard<std::recursive_mutex> g(state_mx);
      if (raft_term != my_raft_term)
      {
        return;
      }
    }

    try
    {
      // Update node_ip
      {
        std::lock_guard g(discovery::node_ips_mx);
        if (discovery::node_ips[node_id] != node_ip)
        {
          logger.debug() << "Node IP updated for " << node_id << std::endl;
          node_ip = discovery::node_ips[node_id];
          sock.close();
        }
      }

      // Ensure socket is opened
      if (!sock.opened())
      {
        sock.connect(node_ip, NODE_PORT_STR);
      }

      // Send the heartbeat
      writer.write(msg);

      // TODO: need to wait for response here
      if (append_entries->entries().size() == 0)
      { // if there was no log replication, skip waiting for response
        continue;
      }
      else
      {
        proto::MessageOut msg_in = reader.read();
        if (msg_in.append_entries().success())
        {
          logger.info() << "Received success from " << node_id << std::endl;
          {
            {
              std::lock_guard<std::mutex> g(acks_mx);
              nodes_acks_map[node_id] += 1;
              nodes_acks_set.erase({node_id, nodes_acks_map[node_id] - 1});
              nodes_acks_set.insert({node_id, nodes_acks_map[node_id]});
              acks_cv.notify_all();
            } 
          }
        }
      }
      // else if (msg_in.append_entries().term() > my_raft_term)
      // {
      //   // fall back to follower
      //   return;
      // }
      // else if (!msg_in.append_entries().success() && msg_in.append_entries().term() == my_raft_term)
      // {
      //   // retry until common log is achieved
      //   auto aux_log_idx = append_entries->prev_log_index();
      //   auto saved_commit_index = append_entries->leader_commit_index();
      //   while (!msg_in.append_entries().success())
      //   { // Retry append entries with lower index
      //     aux_log_idx -= 1;
      //     proto::MessageIn msg_retry;
      //     auto append_entries_retry = msg_retry.mutable_append_entries();
      //     logger.info() << "Retrying heartbeat to " << node_id << "..." << std::endl;
      //     append_entries_retry->set_prev_log_index(aux_log_idx);
      //     append_entries_retry->set_prev_log_term(get_log_entry(aux_log_idx).term);
      //     auto *entry_retry = append_entries_retry->mutable_entries(0);
      //     entry_retry->set_index(aux_log_idx + 1);
      //     entry_retry->set_term(get_log_entry(aux_log_idx + 1).term);
      //     entry_retry->set_command(get_log_entry(aux_log_idx + 1).command);

      //     writer.write(msg_retry);
      //     msg_in = reader.read();
      //   }
      //   aux_log_idx += 1;
      //   while (aux_log_idx <= get_prev_log_index())
      //   { // Fix log
      //     proto::MessageIn msg_fix;
      //     auto append_entries_fix = msg_fix.mutable_append_entries();
      //     append_entries_fix->set_prev_log_index(aux_log_idx);
      //     append_entries_fix->set_prev_log_term(get_log_entry(aux_log_idx).term);
      //     auto *entry_fix = append_entries_fix->mutable_entries(0);
      //     entry_fix->set_index(aux_log_idx + 1);
      //     entry_fix->set_term(get_log_entry(aux_log_idx + 1).term);
      //     entry_fix->set_command(get_log_entry(aux_log_idx + 1).command);

      //     writer.write(msg_fix);
      //     msg_in = reader.read();
      //     aux_log_idx += 1;
      //   }
      //   {
      //     std::lock_guard<std::mutex> g(raft_comm_mx);
      //     if (raft_commit_index == saved_commit_index)
      //     {
      //       std::lock_guard<std::mutex> g(acks_mx);
      //       acks += 1;
      //       acks_cv.notify_all();
      //     }
      //   }

      //   continue;
      // }
      // TODO: update raft_term based on response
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
      // Spawn heartbeat threads
      {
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
    }
    break;
    case Role::Follower:
    {
      auto election_timeout = std::chrono::milliseconds(unif(150, 300)(rng));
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
      my_raft_term += 1;
      update_message_term(my_raft_term);

      {
        std::lock_guard<std::recursive_mutex> g(state_mx);
        raft_role = Role::Candiate;
      }
    }
    break;
    case Role::Candiate:
    {
      // Carry out election

      // Vote for myself
      bool success = false;
      std::mutex votes_mx;
      u32 votes = 0;
      if (!try_cast_vote_for_term())
      {
        goto done;
      }
      votes += 1;

      // TODO: Add way to forfeit election, for situations when leader with
      // higher term pops up.

      // Ask everyone to vote for me
      {
        std::vector<std::thread> threads;

        {
          std::lock_guard<std::mutex> g(discovery::node_ips_mx);
          for (const auto &pair : discovery::node_ips)
          {
            // Don't ask me to vote for myself
            if (pair.first == discovery::node_id)
            {
              continue;
            }

            std::thread t(
                broadcast_message,
                pair.first,
                std::ref(votes),
                std::ref(votes_mx),
                proto::MessageIn::ContentCase::kRequestVote);
            threads.push_back(std::move(t));
          }
        }

        for (auto &t : threads)
        {
          t.join();
        }
      }

      // Check if I won the vote
      if (votes >= (raft_nodes_no + 1) / 2)
      {
        logger.info() << "I won the vote!" << std::endl;
        success = true;
      }

    done:
    {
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
    }
    break;
    }
  }
}

void handle_heartbeat(proto::MessageIn msg_in)
{ // take care of update
  std::lock_guard<std::mutex> g(received_update_mx);
  received_update = true;
  received_update_cv.notify_all();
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
        auto request_vote = msg_in.request_vote();
        if (!update_message_term(request_vote.term()))
        {
          continue;
        }
        handle_heartbeat(msg_in);

        bool success = try_cast_vote_for_term();

        // TODO: Add other checks for vote

        logger.info() << "vote=" << success << " for id=" << request_vote.candidate_id() << std::endl;

        proto::MessageOut msg_out;
        { // Send vote response
          auto request_vote = msg_out.mutable_request_vote();
          {
            std::lock_guard<std::recursive_mutex> g(state_mx);
            request_vote->set_term(raft_term);
          }
          request_vote->set_vote_granted(success);
        }

        writer.write(msg_out);
      }
      break;
      case proto::MessageIn::ContentCase::kAppendEntries:
      { // Handle append entries
        auto append_entries = msg_in.append_entries();
        if (!update_message_term(append_entries.term()))
        { // Term is not valid
          // send error back to "leader"?
          continue;
        }
        handle_heartbeat(msg_in);
        if (append_entries.entries_size() == 0)
        { // Heartbeat
          // logger.info() << "Received heartbeat" << std::endl;
          // not sure if needs sending back
          // proto::MessageOut msg_out;
          // auto append_entries = msg_out.mutable_append_entries();
          // append_entries->set_success(true);
          // writer.write(msg_out);
        }
        else
        { // Log entries
          logger.info() << "Received log entries" << std::endl;
          bool success = false;
          // {
          // std::lock_guard<std::mutex> g(log_mx);
          if (append_entries.prev_log_index() == 0)
          { // First entry
            logger.info() << "First entry" << std::endl;
            success = true;
          }
          else
          {
            if (append_entries.prev_log_index() > my_log.size())
            { // Log is too short, request log fix
              success = false;
            }
            else
            {
            if (get_log_entry(append_entries.prev_log_index()).term == append_entries.prev_log_term())
            { // Log is consistent
              success = true;
            }
              else
              { // Log is inconsistent, request log fix
                success = false;
              }
            }
          }
          if (success)
          { // Append entries

            LogEntry log_entry;
            logger.info() << "Try appending log entries" << std::endl;
            log_entry.index = append_entries.entries(0).index();
            log_entry.term = append_entries.entries(0).term();
            log_entry.command = append_entries.entries(0).command();
            {
              std::lock_guard<std::mutex> g(log_mx);
              my_log.push_back(log_entry);
              logger.info() << "Appended log entry: " << log_entry.command << std::endl;
            }
          }
          // }
          { // Update commit index
            std::lock_guard<std::mutex> g(raft_comm_mx);
            raft_commit_index = append_entries.leader_commit_index();
          }
          raft_leader_id = append_entries.leader_id();
          proto::MessageOut msg_out;
          auto append_entries = msg_out.mutable_append_entries();
          append_entries->set_success(success);
          writer.write(msg_out);
        }
      }
      break;
      default:
      {
        logger.error() << "Unexpected message type: " << msg_in.Content_case() << std::endl;
      }
      break;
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
      logger.info() << "Incoming Raft connection from '" << ipstr << "'..." << std::endl;
    }

    util::Socket sock;
    sock.set_fd(client_sock_fd);

    // handle connection in separate thread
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
        u32 log_entry_no;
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
                nodes_acks_map[discovery::node_id] += 1;
                nodes_acks_set.erase({discovery::node_id, nodes_acks_map[discovery::node_id] - 1});
                nodes_acks_set.insert({discovery::node_id, nodes_acks_map[discovery::node_id]});
              }
              // signal log update to heartbeat worker
              {
                std::lock_guard<std::mutex> g(log_entry_mx);
                new_log_entry = true;
                log_entry_cv.notify_all();
              }
            }
          }
        }

        // wait for commit
        {
          std::unique_lock<std::mutex> g(raft_comm_mx);
          commit_cv.wait(g, [&]()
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
  // TODO:
  std::thread commit_listener_thread(commit_listener_worker);
  std::thread api_listener_thread(api_listener_worker);

  api_listener_thread.join();
  client_listener_thread.join();
  raft_state_thread.join();

  discovery_worker_thread.join();
}
