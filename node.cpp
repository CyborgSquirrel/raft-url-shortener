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

const int BACKLOG = 10;

using unif = std::uniform_int_distribution<std::mt19937::result_type>;

// Environment variables
std::string NODE_IP_OVERRIDE = "";
std::string NODE_PORT_STR;
std::string API_PORT_STR;

std::string DISCOVERY_IP;
std::string DISCOVERY_PORT_STR;

u32 HEARTBEAT_TIMEOUT_MS;
u32 ELECTION_TIMEOUT_MIN_MS;
u32 ELECTION_TIMEOUT_MAX_MS;

u32 SOCK_CONNECT_TIMEOUT_MS;

std::string URL_STORAGE = "/data/helper_urls.txt";
std::string LOG_STORAGE = "/data/log_file.txt";
std::string COMMIT_IDX_STORAGE = "/data/commit_index.txt";
std::string TERM_STORAGE = "/data/term.txt";
std::string PERSISTENCE_INDEX_PATH = "/data/persistence-index.txt";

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

// Nodes number
u32 raft_nodes_no;
u32 raft_majority;

void set_raft_nodes_no(u32 no)
{
  raft_nodes_no = no;
  raft_majority = no / 2 + 1;
}

std::recursive_mutex state_mx; // use reentrant lock to not cause deadlock

std::condition_variable_any my_term_cv; // notify()ed when my_term is updated
u32 my_term = 0;

auto my_role = Role::Follower;
u32 my_leader_id = 0;

// LogEntry
struct LogEntry
{
  u32 term;
  std::string command;
};

struct AppendEntryResult
{
  i32 log_index;
  std::string short_url;
};

// Log
std::vector<LogEntry> my_log;
std::recursive_mutex my_log_mx;
std::condition_variable_any my_log_cv; // notifiy()ed, when log is updated, only for leader

i32 my_log_index()
{
  std::lock_guard<std::recursive_mutex> g(my_log_mx);
  return ((i32)my_log.size()) - 1;
}

struct LogEntryHandler {
  bool append_entry(LogEntry &entry, bool is_leader) {
    std::lock_guard<std::recursive_mutex> g(my_log_mx);

    // Commit to Log Storage
    std::ofstream fout(LOG_STORAGE, std::ios::app);
    if (!fout.good()) {
      logger.error() << "Failed to open log file for writing" << std::endl;
      return false;
    }

    fout << entry.term << " " << entry.command << std::endl;
    my_log.push_back(entry);

    // If leader, notify
    if (is_leader) {
      my_log_cv.notify_all();
    } else {
      logger.info() << "my_log.size()=" << my_log.size() << std::endl;
    }

    logger.info() << "Appended log entry: " << entry.term << " " << entry.command << std::endl;

    return true;
  }

  std::vector<LogEntry> get_entries() {
    std::lock_guard<std::recursive_mutex> g(my_log_mx);
    
    std::ifstream fin(LOG_STORAGE);
    if (!fin.good()) {
      logger.error() << "Failed to open log file for reading" << std::endl;
      return {};
    }

    std::vector<LogEntry> entries;
    LogEntry log_entry;
    while (fin >> log_entry.term >> log_entry.command) {
      entries.push_back(log_entry);
    }

    return entries;
  }
};

LogEntryHandler log_handler;

AppendEntryResult append_log_entry(const std::string &command, const std::string &url)
{ // Create entry as a leader
  LogEntry log_entry;
  i32 index;
  {
    std::lock_guard<std::recursive_mutex> g(state_mx);
    log_entry.term = my_term;
  }
  logger.debug() << "[url='" << url << "'] Generating shortened version..." << std::endl;
  std::string short_url = generate_short_url(URL_STORAGE);
  logger.debug() << "[url='" << url << "'] Generated shortened version!" << std::endl;
  log_entry.command = url + " " + short_url;
  
  if (!log_handler.append_entry(log_entry, true)) {
    logger.error() << "Failed to append log entry: " << log_entry.command << std::endl;
    return {};
  }
  index = my_log.size() - 1;

  logger.info() << "Appended log entry: " << index << " " << log_entry.term << " " << log_entry.command << std::endl;

  AppendEntryResult result;
  result.log_index = index;
  result.short_url = short_url;

  return result;
}

std::mutex my_commit_index_mx;
std::condition_variable my_commit_index_cv;
i32 my_commit_index;

void update_my_commit_index(i32 commit_index)
{
  std::lock_guard<std::mutex> g(my_commit_index_mx);

  std::ofstream fout(COMMIT_IDX_STORAGE, std::ios::trunc);
  if (!fout.good()) {
    logger.error() << "Failed to open commit index file for writing" << std::endl;
    return;
  }

  // Backup commit index
  fout << commit_index;
  
  // Update internal state
  my_commit_index = commit_index;
  
  my_commit_index_cv.notify_all();
}

i32 get_my_commit_index()
{
  std::lock_guard<std::mutex> g(my_commit_index_mx);
  
  std::ifstream fin(COMMIT_IDX_STORAGE);
  if (!fin.good()) {
    logger.error() << "Failed to open commit index file for reading" << std::endl;
    return -1;
  }

  i32 commit_index;
  fin >> commit_index;

  return commit_index;
}

void restore_my_term()
{
  std::lock_guard<std::recursive_mutex> g(state_mx);

  std::ifstream fin(TERM_STORAGE);
  if (!fin.good())
  {
    my_term = 0;
  }
  else
  {
    fin >> my_term;
  }
}

// Discovery service
namespace discovery
{
  const std::string ID_PATH = "/data/raft-id";

  // Node id
  u32 my_node_id = 0;
  std::mutex my_node_id_mx;
  std::condition_variable my_node_id_cv;

  // Node ips
  std::mutex node_ips_mx;
  std::map<u32, std::string> node_ips;

  void worker()
  {
    // Connect to discovery service
    logger.info() << "[discovery] Connecting..." << std::endl;

    util::Socket sock;
    sock.set_connect_timeout_ms(SOCK_CONNECT_TIMEOUT_MS);
    sock.connect(DISCOVERY_IP, DISCOVERY_PORT_STR);

    util::MessageWriter<proto::DiscoveryReq> writer(sock);
    util::MessageReader<proto::DiscoveryResp> reader(sock);

    {
      std::lock_guard g(my_node_id_mx);

      // Recover id from file
      {
        std::ifstream fin(ID_PATH);
        proto::NodeRegisterResp node_register;
        if (fin.good())
        {
          logger.info() << "Recovering id..." << std::endl;
          node_register.ParseFromIstream(&fin);
          my_node_id = node_register.id();
        }
      }

      // Register + ask for id if necessary
      {
        logger.info() << "[discovery] Registering..." << std::endl;

        proto::DiscoveryReq msg_req;
        {
          auto node_register = msg_req.mutable_node_register();
          node_register->set_id(my_node_id);
          node_register->set_ip_override(NODE_IP_OVERRIDE);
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
        my_node_id = node_register->id();

        // Save id to file
        {
          std::ofstream fout(ID_PATH);
          node_register->SerializeToOstream(&fout);
        }
      }

      my_node_id_cv.notify_all();
    }

    // Subscribe to discovery
    {
      logger.info() << "[discovery] Subscribing..." << std::endl;

      proto::DiscoveryReq msg_req;
      msg_req.mutable_node_subscribe();
      writer.write(msg_req);
    }

    // Listen to node updates
    while (true)
    {
      logger.debug() << "[discovery] Update..." << std::endl;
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
        logger.debug() << "[discovery] Unknown message type " << msg_resp.Content_case() << std::endl;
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
          logger.debug() << "node_ips[" << node.id() << "] = " << node.ip() << std::endl;
        }
      }
    }
  }
}

// Vote casting
std::mutex i_voted_mx;
bool i_voted = false;

// Returns true if the vote was successful, and false otherwise.
bool try_grant_vote()
{
  std::lock_guard<std::mutex> g(i_voted_mx);
  if (i_voted)
  {
    return false;
  }
  i_voted = true;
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
  if (my_term > term)
  {
    return TermStatus::ImAhead;
  }
  else if (my_term < term)
  {
    {
      std::lock_guard<std::mutex> g(i_voted_mx);
      i_voted = false;
    }
    my_leader_id = 0;
    {
      std::lock_guard<std::recursive_mutex> g(state_mx);
      my_term = term;
      std::ofstream fout(TERM_STORAGE);
      fout << my_term;
      my_term_cv.notify_all();
    }
    return TermStatus::ImBehind;
  }
  else
  {
    return TermStatus::ImSynced;
  }
}

void request_vote_worker(
  u32 node_id,
  u32 worker_raft_term,
  u32 &votes,
  std::mutex &votes_mx)
{
  try {
    // Get IP of node
    std::string node_ip;
    {
      std::lock_guard g(discovery::node_ips_mx);
      node_ip = discovery::node_ips[node_id];
    }
  
    // Connect to node
    util::Socket sock;
    sock.set_connect_timeout_ms(SOCK_CONNECT_TIMEOUT_MS);
    sock.connect(node_ip, NODE_PORT_STR);

    util::MessageWriter<proto::MessageIn> writer(sock);
    util::MessageReader<proto::MessageOut> reader(sock);

    // Ask node for vote
    {
      logger.info() << "Asking for vote from " << node_id << std::endl;
      auto msg = proto::MessageIn();
      {
        auto request_vote = msg.mutable_request_vote();
        request_vote->set_candidate_id(discovery::my_node_id);
        request_vote->set_term(worker_raft_term);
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

          if (worker_raft_term < msg.request_vote().term())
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

void update_node_ack(
    u32 node_id,
    i32 log_index)
{
  std::lock_guard<std::mutex> g(acks_mx);
  if (log_index == nodes_acks_map[node_id])
  {
    return;
  }

  nodes_acks_set.erase({node_id, nodes_acks_map[node_id]});
  nodes_acks_map[node_id] = log_index;
  nodes_acks_set.insert({node_id, nodes_acks_map[node_id]});
  acks_cv.notify_all();
}

// Supervise ACKs from followers, and update raft_commit_index accordingly, once
// enough nodes have issued an ACK.
void acks_supervisor_worker(
  u32 worker_term)
{
  i32 worker_commit_index = -1;
  {
    std::lock_guard<std::mutex> g(my_commit_index_mx);
    worker_commit_index = my_commit_index;
  }

  while (true)
  {
    i32 new_commit_index = -1;
    {
      std::unique_lock<std::mutex> g(acks_mx);
      acks_cv.wait(g);
      
      auto it = nodes_acks_set.begin();
      std::advance(it, raft_majority - 1);
      new_commit_index = it->second;
    }

    if (new_commit_index > worker_commit_index)
    {
      worker_commit_index = new_commit_index;
      update_my_commit_index(worker_commit_index);
    }

    logger.info() << "Received enough acks for " << worker_commit_index << " index."<< std::endl;

    { // Check if the term has changed, and this worker is no longer necessary
      std::lock_guard<std::recursive_mutex> g(state_mx);
      if (my_term != worker_term)
      {
        return;
      }
    }

  }
}

// Persists committed entries to long storage.
void persistence_worker()
{
  i32 persistence_index = -1;

  { // Restore persistence index (if necessary)
    std::ifstream fin(PERSISTENCE_INDEX_PATH);
    if (fin.good()) {
      fin >> persistence_index;
    }
  }

  while (true)
  {
    // Wait for commit index to increase
    i32 new_persistence_index = -1;
    {
      std::unique_lock<std::mutex> g(my_commit_index_mx);
      my_commit_index_cv.wait(g, [&](){ return persistence_index <= my_commit_index; });
      new_persistence_index = my_commit_index;
    }
    
    // Commit to state machine
    // Write to URL_STORAGE
    {
      std::ofstream fout(URL_STORAGE, std::ios::app);
      while (persistence_index <= new_persistence_index)
      {
        if (persistence_index >= 0)
        {
          LogEntry log_entry;
          {
            std::lock_guard<std::recursive_mutex> g(my_log_mx);
            log_entry = my_log[persistence_index];
          }

          fout << log_entry.command << std::endl;
          fout.flush();
        }

        persistence_index += 1;

        {
          std::ofstream fout(PERSISTENCE_INDEX_PATH);
          fout << persistence_index;
        }
      }
    }
    logger.info() << "Committed to state machine" << std::endl;
  }
}

// This worker is responsible for:
// - Replicating the leader's log to the follower.
// - Reassuring the follower that leader is alive.
void log_replication_worker(
    u32 node_id,
    u32 worker_term)
{
  std::string node_ip;

  util::Socket sock;
  sock.set_connect_timeout_ms(SOCK_CONNECT_TIMEOUT_MS);
  util::MessageWriter<proto::MessageIn> writer(sock);
  util::MessageReader<proto::MessageOut> reader(sock);

  auto heartbeat_timeout = std::chrono::milliseconds(HEARTBEAT_TIMEOUT_MS);

  i32 follower_next_log_index = 0;
  {
    std::lock_guard<std::recursive_mutex> g(my_log_mx);
    follower_next_log_index = my_log.size();
  }

  bool prev_iter_error = false;

  while (true)
  {
    proto::MessageIn msg_in;
    auto append_entries_in = msg_in.mutable_append_entries();
    append_entries_in->set_leader_id(discovery::my_node_id);
    append_entries_in->set_term(worker_term);
    append_entries_in->set_prev_log_index(follower_next_log_index-1);
    
    // Wait for either:
    // - heartbeat timeout to run out, or
    // - follower's log to become out of sync
    {
      std::unique_lock<std::recursive_mutex> g(my_log_mx);
      my_log_cv.wait_for(
        g,
        heartbeat_timeout,
        [&]() {
          return (
            // NOTE: If there was an error on the previous iteration, we wait
            // for the entire duration of the heartbeat, so that we don't hammer
            // a potentially non-existing server with connection requests.
            !prev_iter_error
            && follower_next_log_index <= my_log_index()
          );
        }
      );

      prev_iter_error = false;
      
      if (follower_next_log_index-1 < 0)
      {
        append_entries_in->set_prev_log_term(0);
      }
      else
      {
        append_entries_in->set_prev_log_term(my_log[follower_next_log_index-1].term);
      }

      if (follower_next_log_index <= my_log_index())
      { // Follower's log is *out of sync*, send actual entries.
        auto entry = append_entries_in->add_entries();
        entry->set_command(my_log[follower_next_log_index].command);
        entry->set_term(my_log[follower_next_log_index].term);
      }
      else
      { // Follower's log is *in sync*, send heartbeat.
        // do nothing
      }
    }

    { // Update commit_index
      std::lock_guard<std::mutex> g(my_commit_index_mx);
      append_entries_in->set_leader_commit_index(my_commit_index);
    }

    { // Check if the term has changed, and this worker is no longer necessary
      std::lock_guard<std::recursive_mutex> g(state_mx);
      if (my_term != worker_term)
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
        follower_next_log_index -= 1;
        if (follower_next_log_index < 0)
        { // Just in case...
          follower_next_log_index = 0;
          logger.error() << "Follower log index fell below 0" << std::endl;
        }
      }
      else
      {
        follower_next_log_index += append_entries_in->entries_size();
        if (append_entries_out.term() == worker_term)
        { // We can only start committing logs, once follower reaches our term
          update_node_ack(node_id, follower_next_log_index-1);
        }
      }
    }
    catch (const util::SocketException &ex)
    {
      logger.info() << "SocketException: " << ex.what() << std::endl;
      prev_iter_error = true;
    }
  }
}

// Raft state worker
std::mutex received_update_mx;
std::condition_variable received_update_cv;
bool received_update = false;

void raft_state_worker()
{
  u32 worker_term;
  {
    std::lock_guard<std::recursive_mutex> g(state_mx);
    worker_term = my_term;
  }

  while (true)
  {
    switch (my_role)
    {
    case Role::Leader:
    {
      { // Spawn ACK supervisor
        std::thread t(acks_supervisor_worker, worker_term);
        t.detach();
      }
      
      { // Spawn log replication threads
        std::lock_guard<std::mutex> g(discovery::node_ips_mx);
        for (const auto &pair : discovery::node_ips)
        {
          if (pair.first == discovery::my_node_id)
          {
            continue;
          }

          std::thread t(log_replication_worker, pair.first, worker_term);
          t.detach();
        }
      }

      // Wait for us to be demoted from leader
      {
        std::unique_lock<std::recursive_mutex> g(state_mx);
        my_term_cv.wait(g, [&]()
                      { return my_term != worker_term; });
        worker_term = my_term;
        my_role = Role::Follower;

        {
          std::lock_guard<std::mutex> g(acks_mx);

          // Clear out acks-related stuff
          nodes_acks_map.clear();
          nodes_acks_set.clear();

          // Wake up ACKs supervisor, so that it can shut itself down
          acks_cv.notify_all();
        }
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
        worker_term = my_term;
      }
      worker_term += 1;
      update_term(worker_term);

      {
        std::lock_guard<std::recursive_mutex> g(state_mx);
        my_role = Role::Candiate;
      }
    } break;
    case Role::Candiate:
    {
      // Carry out election

      // Vote for myself
      bool success = false;
      u32 votes = 0;
      if (!try_grant_vote())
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
            if (pair.first == discovery::my_node_id)
            { // Don't ask myself to vote for myself
              continue;
            }

            std::thread t(
              request_vote_worker,
              pair.first,
              worker_term,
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
      if (votes >= raft_majority)
      {
        success = true;
      }

      done: {
        std::unique_lock<std::recursive_mutex> g(state_mx);
        if (success)
        {
          logger.info() << "I won the vote!" << std::endl;

          my_role = Role::Leader;
          my_leader_id = discovery::my_node_id;

          std::lock_guard<std::mutex> g(acks_mx);
          for (const auto &pair : discovery::node_ips)
          {
            nodes_acks_map[pair.first] = -1;
            nodes_acks_set.insert({pair.first, -1});
          }
        }
        else
        {
          logger.info() << "I lost the vote!" << std::endl;
          my_role = Role::Follower;
        }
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
        my_leader_id = append_entries.leader_id();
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
          bool vote_granted = try_grant_vote();
          request_vote_out->set_vote_granted(vote_granted);
        }

        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          request_vote_out->set_term(my_term);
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

          { // Log stuff

            // Check my log matches leader's
            std::unique_lock<std::recursive_mutex> g(my_log_mx);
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
            while (my_log_index() > append_entries_in.prev_log_index())
            {
              logger.info() << "Popped log entry: " << my_log.back().command << std::endl;
              my_log.pop_back();
            }

            update_my_commit_index(std::min(
              my_log_index(),
              append_entries_in.leader_commit_index()
            ));
          }

          // Append new entries to log
          for (const auto &proto_entry : append_entries_in.entries())
          {
            LogEntry log_entry;
            log_entry.term = proto_entry.term();
            log_entry.command = proto_entry.command();

            success = log_handler.append_entry(log_entry, false);
          }

          success = true;
        }

        done:

        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          append_entries_out->set_term(my_term);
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
        std::string result = get_long_url(msg_in.url(), URL_STORAGE);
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
          msg_out.set_error("URL not found:(");
        }
        writer.write(msg_out);
      }
      else if (msg_in.command() == SET)
      { // Handle set request
        AppendEntryResult app_entry_res;
        {
          std::lock_guard<std::recursive_mutex> g(state_mx);
          {
            if (my_role != Role::Leader)
            { // Not a leader, reject request
              logger.info() << "I'm not a leader, can't process this request :(" << std::endl;
              proto::ClientResponse msg_out;
              msg_out.set_success(false);
              msg_out.set_error("Not a leader");
              writer.write(msg_out);
            }
            else
            { // Leader, append to log and notify heartbeat worker
              logger.info() << "[url='" << msg_in.url() << "'] Leader here, processing SET request..." << std::endl;

              std::string url_already_there = check_url_already_committed(msg_in.url(), URL_STORAGE);

              if (url_already_there != "")
              {
                logger.info() << "URL already exists" << std::endl;
                proto::ClientResponse msg_out;
                msg_out.set_success(false);
                msg_out.set_error("URL already exists");
                msg_out.set_result(url_already_there);
                writer.write(msg_out);
                continue;
              }

              // append to my log
              app_entry_res = append_log_entry(msg_in.command(), msg_in.url());

              logger.debug() << "[url='" << msg_in.url() << "'] Committing..." << std::endl;
              update_node_ack(discovery::my_node_id, app_entry_res.log_index);
            }
          }
        }

        // wait for commit
        {
          std::unique_lock<std::mutex> g(my_commit_index_mx);
          my_commit_index_cv.wait(g, [&]()
                          { return my_commit_index >= app_entry_res.log_index; });
        }

        logger.debug() << "[url='" << msg_in.url() << "'] Committed!" << std::endl;
        logger.info() << "Request committed" << std::endl;
        proto::ClientResponse msg_out;
        msg_out.set_success(true);
        msg_out.set_result(app_entry_res.short_url);
        writer.write(msg_out);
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
  set_raft_nodes_no(std::atoi(util::getenv("NODES_NO").c_str()));
  
  try
  {
    NODE_IP_OVERRIDE = util::getenv("NODE_IP_OVERRIDE");
  }
  catch (const std::runtime_error &ex)
  {
    // do nothing
  }

  NODE_PORT_STR = util::getenv("NODE_PORT");
  API_PORT_STR = util::getenv("API_PORT");

  DISCOVERY_IP = util::getenv("DISCOVERY_IP");
  DISCOVERY_PORT_STR = util::getenv("DISCOVERY_PORT");

  // Initialize the log
  my_log = log_handler.get_entries();

  // Get commit index
  my_commit_index = get_my_commit_index();

  restore_my_term();

  HEARTBEAT_TIMEOUT_MS = std::stoi(util::getenv("HEARTBEAT_TIMEOUT_MS"));
  ELECTION_TIMEOUT_MIN_MS = std::stoi(util::getenv("ELECTION_TIMEOUT_MIN_MS"));
  ELECTION_TIMEOUT_MAX_MS = std::stoi(util::getenv("ELECTION_TIMEOUT_MAX_MS"));
  
  SOCK_CONNECT_TIMEOUT_MS = std::stoi(util::getenv("SOCK_CONNECT_TIMEOUT_MS"));

  // Launch discovery thread
  std::thread discovery_worker_thread(discovery::worker);

  // Wait for us to be assigned a node_id
  logger.info() << "Waiting for node_id..." << std::endl;
  {
    std::unique_lock<std::mutex> g(discovery::my_node_id_mx);
    discovery::my_node_id_cv.wait(g, []()
                               { return discovery::my_node_id != 0; });
  }

  // PLS don't cause threading issues -_-
  logger = util::Logger("node-" + std::to_string(discovery::my_node_id));

  // TODO: Create url_storage.txt file if it doesn't exist

  // Launch more threads
  std::thread raft_state_thread(raft_state_worker);
  std::thread client_listener_thread(client_listener_worker);
  std::thread persistence_thread(persistence_worker);
  std::thread api_listener_thread(api_listener_worker);

  api_listener_thread.join();
  client_listener_thread.join();
  persistence_thread.join();
  raft_state_thread.join();

  discovery_worker_thread.join();
}
