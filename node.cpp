// Raft node

#include <iostream>
#include "proto.gen/cpp/main.pb.h"

int main() {
  std::cout << "Greetings, raft node speaking!" << std::endl;
  auto t = Test();
}
