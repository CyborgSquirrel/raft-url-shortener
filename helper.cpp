// C includes
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>

// CPP includes
#include <iostream>
#include <thread>
#include <map>
#include <mutex>
#include <unistd.h>

// Our includes
#include "util.hpp"
#include "proto.gen/cpp/main.pb.h"

using namespace std::chrono_literals;
using util::u32;
using util::i32;
using util::logger;

// Environment variables
std::string API_PORT_STR;
std::string DISCOVERY_PORT_STR;
std::string DISCOVERY_IP;

u32 SOCK_CONNECT_TIMEOUT_MS;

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
        sock.set_connect_timeout_ms(SOCK_CONNECT_TIMEOUT_MS);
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
                    logger.error() << "Unexpected message type: " << msg_resp.Content_case() << std::endl;
                    logger.info() << "Try again..." << std::endl;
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

std::string pick_random_node() {
    std::lock_guard g(discovery::node_ips_mx);
    if (discovery::node_ips.empty()) {
        return "";
    }

    auto it = discovery::node_ips.begin();
    std::advance(it, std::rand() % discovery::node_ips.size());
    return it->second;
}

// Helper service
void send_requests() {
    while (true) {
        // Seed the random number generator
        std::srand(std::time(nullptr));

        // Select command basedd on user input
        std::string input_url;
        int command_int;
        std::string node_ip = pick_random_node();
        std::map<u32, std::string>::iterator nodes_it;

        std::cout << "Enter command: \n (1): get \n (2): set \n";
        std::cin >> command_int;

        std::cout << "Enter URL: ";
        std::cin >> input_url;

        // SET command, then helper will try every node until it finds the leader
        if (command_int == 2) {
            {
                std::lock_guard g(discovery::node_ips_mx);
                if (!discovery::node_ips.empty()) {
                    nodes_it = discovery::node_ips.begin();
                    node_ip = nodes_it->second;
                } else {
                    logger.info() << "No nodes available" << std::endl;
                    std::this_thread::sleep_for(1s);
                    continue;
                }
            }
        }

        bool msg_success = false;

        while(!msg_success) {
            try {
                // Connect to node
                util::Socket sock;
                sock.connect(node_ip, API_PORT_STR);

                util::MessageWriter<proto::ClientRequest> writer(sock);
                util::MessageReader<proto::ClientResponse> reader(sock);

                auto msg_req = proto::ClientRequest();
                msg_req.set_url(input_url);

                if (command_int == 1) {
                    // GET command
                    msg_req.set_command(GET);
                } else if (command_int == 2) {
                    // SET command
                    msg_req.set_command(SET);
                } else {
                    logger.error() << "Something went wrong. Invalid command, try again." << std::endl;
                    break;
                }
            
                writer.write(msg_req);
                logger.info() << "[url='" << input_url << "'] Sent request" << std::endl;

                // Wait for response
                proto::ClientResponse msg_resp = reader.read();
                if (msg_resp.success()) {
                    logger.info() << "[url='" << input_url << "'] Received response: " << msg_resp.result() << std::endl;
                    msg_success = true;
                } else if (msg_resp.error() == "Not a leader"){
                    {
                        // Get next node
                        std::lock_guard g(discovery::node_ips_mx);
                        if (++nodes_it == discovery::node_ips.end()) {
                            nodes_it = discovery::node_ips.begin();
                        }
                        node_ip = nodes_it->second;
                    }
                } else if (msg_resp.error() == "URL already exists"){
                    logger.info() << "URL already exists in the system. Corresponding short URL: " << msg_resp.result() << std::endl;
                    break;
                }
                else {
                    logger.error() << "Request failed: " << msg_resp.error() << " Try again." << std::endl;
                    break;
                }
            } catch (const util::SocketException &ex) {
                logger.error() << "SocketException: "  << ex.what() << std::endl;

                // pls work :fingers_crossed:
                if (command_int == 1) {
                    node_ip = pick_random_node();
                } else if (command_int == 2) {
                    std::lock_guard g(discovery::node_ips_mx);
                    if (++nodes_it == discovery::node_ips.end()) {
                        nodes_it = discovery::node_ips.begin();
                    }
                    node_ip = nodes_it->second;
                } else {
                    // oh no
                }
            }
        }

        // Sleep for a while before sending another request
        std::this_thread::sleep_for(1s);

    }
}

int main() {
    logger = util::Logger("helper");

    logger.info() << "Greetings, Helper speaking!" << std::endl;

    // Environment variables
    API_PORT_STR = util::getenv("API_PORT");
    DISCOVERY_PORT_STR = util::getenv("DISCOVERY_PORT");
    DISCOVERY_IP = util::getenv("DISCOVERY_IP");

    SOCK_CONNECT_TIMEOUT_MS = std::stoi(util::getenv("SOCK_CONNECT_TIMEOUT_MS"));

    // Launch discovery thread
    std::thread discovery_worker_thread(discovery::worker);

    // Sleep for a while to allow discovery to connect
    sleep(2);

    // Send requests to nodes
    std::thread request_thread(send_requests);

    discovery_worker_thread.join();
    request_thread.join();
}
