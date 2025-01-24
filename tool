#!/usr/bin/env bash

set -e
set -x

source vars.env

DOCKER_LABEL=cbdp

Panic () {
  printf %s "$1"
  exit 1
}

# Builder

BuilderBuild () {
  docker build --label "$DOCKER_LABEL" -t cbdp_builder --target builder .
}

BuilderRun () {
  BuilderBuild
  docker run \
    --label "$DOCKER_LABEL" \
    --mount "type=bind,source=.,target=/cbdp/" \
    cbdp_builder \
    "$@"
}

# Compile protobuf

ProtoGenInner () {
  mkdir -p proto.gen/cpp
  protoc --cpp_out=proto.gen/cpp main.proto
}

ProtoGen () {
  BuilderRun ./tool proto-gen-inner
}

# Build executables

ExecutablesBuildInner () {
  ProtoGenInner
  
  mkdir -p target
  g++ -Wall -fsanitize=address node.cpp -o target/node
  g++ -Wall -fsanitize=address discovery.cpp -o target/discovery
}

ExecutablesBuild () {
  BuilderRun ./tool executables-build-inner
}

# Run on Docker

DockerBuild () {
  ExecutablesBuild

  docker build --label "$DOCKER_LABEL" -t cbdp_node --target node .
  docker build --label "$DOCKER_LABEL" -t cbdp_discovery --target discovery .
}

Main () {
  # Parse general args
  action="$1"; shift

  while true; do
    case "$1" in
      *)
        break
      ;;
    esac
  done

  # Act out action
  case "$action" in
    proto-gen-inner)
      ProtoGenInner "$@"
    ;;
    proto-gen)
      ProtoGen "$@"
    ;;
    
    executables-build-inner)
      ExecutablesBuildInner "$@"
    ;;
    executables-build)
      ExecutablesBuild "$@"
    ;;

    docker-build)
      DockerBuild "$@"
    ;;

    docker-compose)
      DockerBuild
      docker compose "$@"
    ;;

    *)
      Panic "Unknown command '$action'"
    ;;
  esac
}

Main "$@"
