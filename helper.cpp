// C includes
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>

// CPP includes
#include <iostream>
#include <random>
#include <thread>
#include <map>
#include <mutex>
#include <fstream>
#include <chrono>
#include <unistd.h>

// Our includes
#include "util.hpp"
#include "proto.gen/cpp/main.pb.h"

using namespace std::chrono_literals;
using util::u32;
using util::i32;
using util::logger;

// Environment variables
std::string HELPER_PORT_STR;
std::string NODE_PORT_STR;
std::string DISCOVERY_PORT_STR;
std::string DISCOVERY_IP = "discovery"; // TODO env var

// Commands
const char *GET = "get";
const char *SET = "set";

// Discovery service
namespace discovery {
    // Node ips
    std::mutex node_ips_mx;
    std::map<u32, std::string> node_ips;
    
    void worker() {
        // Connect to discovery service
        logger.info() << "Connecting to discovery..." << std::endl;

        util::Socket sock;
        sock.connect(DISCOVERY_IP, DISCOVERY_PORT_STR);

        util::MessageWriter<proto::DiscoveryReq> writer(sock);
        util::MessageReader<proto::DiscoveryResp> reader(sock);

        logger.info() << "Registering with discovery..." << std::endl;

        // Subscribe to discovery
        proto::DiscoveryReq msg_req;
        auto node_register = msg_req.mutable_helper_subscribe();
        writer.write(msg_req);

        while (true) {
            proto::DiscoveryResp msg_resp = reader.read();
            switch (msg_resp.Content_case()) {
                case proto::DiscoveryResp::kNodeSubscribe: {
                    // do nothing
                }break;
                default: {
                    continue;
                }break;
            }

            auto node_subscribe = msg_resp.node_subscribe();

            // Update node_ips
            {
                std::lock_guard<std::mutex> g(node_ips_mx);
                node_ips.clear();
                for (const auto &node : node_subscribe.nodes()) {
                    node_ips[node.id()] = node.ip();
                    logger.info() << "Node " << node.id() << " has IP " << node.ip() << std::endl;
                }
            }
        }
    }
}

std::vector<std::string> get_urls(std::ifstream &file) {
    std::vector<std::string> urls;
    std::string url;
    while (std::getline(file, url)) {
        urls.push_back(url);
    }
    return urls;
}

// Helper service
void send_requests(std::vector<std::string> urls) {
    while (true) {
        // Seed the random number generator
        std::srand(std::time(nullptr));

        // Select random node
        std::string node_ip;
        {
            std::lock_guard g(discovery::node_ips_mx);
            if (!discovery::node_ips.empty()) {
                int random_index = std::rand() % discovery::node_ips.size();
                auto it = discovery::node_ips.begin();
                std::advance(it, random_index);

                node_ip = it->second;
            } else {
                logger.info() << "No nodes available" << std::endl;
                std::this_thread::sleep_for(1s);
                continue;
            }
        }

        // Connect to node
        logger.info() << "Connecting to node " << node_ip << std::endl;
        util::Socket sock;
        sock.connect(node_ip, NODE_PORT_STR);

        util::MessageWriter<proto::MessageIn> writer(sock);
        util::MessageReader<proto::MessageOut> reader(sock);

        // Choose command
        const char *command = GET; // TODO: for now only READ, later also WRITE

        int random_index = std::rand() % urls.size();

        // Send command
        auto msg_req = proto::MessageIn();
        auto request = msg_req.mutable_client_request();
        request->set_command(command);
        request->set_url(urls[random_index]);

        writer.write(msg_req);

        // Wait for response
        auto msg_resp = reader.read();
        auto response = msg_resp.client_response();
        if (response.success()) {
            logger.info() << "Received response: " << response.result() << std::endl;
        } else {
            logger.error() << "Request failed: " << response.error() << std::endl;
        }


        // Sleep for a while before sending another request
        std::this_thread::sleep_for(2s);

    }
}

int main() {
    logger = util::Logger("helper");

    logger.info() << "Greetings, Helper speaking!" << std::endl;

    // File to read URLs from
    std::ifstream file("helper_urls.txt");
    if (!file.is_open()) {
        logger.error() << "Could not open file helper_urls.txt" << std::endl;
        return 1;
    }

    std::vector<std::string> urls = get_urls(file);

    if(urls.empty()) {
        logger.error() << "No URLs found in file helper_urls.txt" << std::endl;
        return 1;
    }

    // Environment variables
    HELPER_PORT_STR = util::getenv("HELPER_PORT");
    NODE_PORT_STR = util::getenv("NODE_PORT");
    DISCOVERY_PORT_STR = util::getenv("DISCOVERY_PORT");

    // Launch discovery thread
    std::thread discovery_worker_thread(discovery::worker);

    // Sleep for a while to allow discovery to connect
    sleep(2);

    // Send requests to nodes
    std::thread request_thread(send_requests, urls);

    discovery_worker_thread.join();
    request_thread.join();
}
