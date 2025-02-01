// C includes
#include <arpa/inet.h>

// CPP includes
#include <iostream>

// Our includes
#include "util.hpp"
#include "proto.gen/cpp/main.pb.h"

using namespace std::chrono_literals;
using util::u32;
using util::i32;
using util::logger;

// Environment variables
std::string PORT_STR;
std::string DISCOVERY_PORT_STR;
std::string DISCOVERY_IP = "discovery"; // TODO env var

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

        proto::DiscoveryResp msg_resp = reader.read();

        // switch (msg_resp.Content_case()) {
        //     case proto::DiscoveryResp::kNodeSubscribe: {
        //         // do nothing
        //         } break;
        //         default: {
        //         continue;
        //         } break;
        //     }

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

int main() {
    logger = util::Logger("helper");

    std::cout << "Greetings, Helper speaking!" << std::endl;

    // Environment variables
    PORT_STR = util::getenv("HELPER_PORT");
    DISCOVERY_PORT_STR = util::getenv("DISCOVERY_PORT");

    // Launch discovery thread
    std::thread discovery_worker_thread(discovery::worker);

    discovery_worker_thread.join();
}