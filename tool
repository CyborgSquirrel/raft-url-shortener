#!/usr/bin/env bash

set -e
set -x

source vars.env

DOCKER_LABEL=cbdp
PROTO_CPP_OUT=proto.gen/cpp

Panic () {
  printf '%s\n' "$1"
  exit 1
}

CXX () {
  # bear --append -- g++ -g -Wall -fsanitize=address -lprotobuf "$@"
  bear --append -- g++ -g -Wall -lprotobuf "$@"

  # g++ -Wall -fsanitize=address -lprotobuf "$@"
}

_DockerCompose () {
  command -v docker-compose &> /dev/null && {
    docker-compose "$@"
    return "$?"
  }

  docker compose "$@"
  return "$?"
}

# Builder

BuilderBuild () {
  docker build --label "$DOCKER_LABEL" -t cbdp_builder --target builder .
}

BuilderRun () {
  BuilderBuild
  docker run \
    --label "$DOCKER_LABEL" \
    --user "$(id -u):$(id -g)" \
    --mount "type=bind,source=.,target=/cbdp/" \
    cbdp_builder \
    "$@"
}

# Compile protobuf

ProtoGenInner () {
  mkdir -p proto.gen/cpp
  protoc "--cpp_out=$PROTO_CPP_OUT" main.proto

  # NOTE: Hack to get rid of protobuf wrong version error, when trying to use
  # clangd as LSP, with a slightly different version of protobuf.
  sed -i -e '1,20s*#error*// \0*' $PROTO_CPP_OUT/*.h
}

ProtoGen () {
  BuilderRun ./tool proto-gen-inner
}

# Build executables

ExecutablesBuildInner () {
  ProtoGenInner
  
  mkdir -p target
  CXX -fsanitize=address node.cpp $PROTO_CPP_OUT/*.cc -o target/node
  # CXX discovery.cpp $PROTO_CPP_OUT/*.cc -o target/discovery
  CXX discovery.cpp -o target/discovery
}

ExecutablesBuild () {
  BuilderRun ./tool executables-build-inner

  # NOTE Dreadful hack to make paths be relative to this directory, instead of
  # being relative to /cbdp directory in builder container.
  [ -f compile_commands.json ] && {
    local pwd
    pwd="$BASH_SOURCE"
    pwd="$( realpath "$pwd" )"
    pwd="$( dirname "$pwd" )"
    pwd="$( echo "$pwd" | sed 's_/_\\/_g' )"
    echo "$pwd"
    sed -i $"s/: \"\/cbdp/: \"$pwd/g" compile_commands.json
  }
}

# Run on Docker

DockerBuild () {
  ExecutablesBuild

  docker build --label "$DOCKER_LABEL" -t cbdp_node --target node .
  docker build --label "$DOCKER_LABEL" -t cbdp_discovery --target discovery .
}

DockerKillall () {
  local to_kill=$( docker ps --filter='label=cbdp' --format=json | jq -r .ID )
  [ -n "$to_kill" ] && {
    docker kill $to_kill
  }
  docker container prune -f --filter label=cbdp
}

Main () {
  # Parse general args
  while true; do
    case "$1" in
      *)
        break
      ;;
    esac
  done

  action="$1"; shift

  # Act out action
  case "$action" in
    builder-run)
      BuilderRun "$@"
    ;;
    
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
    docker-killall)
      DockerKillall "$@"
    ;;

    docker-compose)
      DockerBuild
      _DockerCompose "$@"
    ;;

    *)
      Panic "Unknown command '$action'"
    ;;
  esac
}

Main "$@"
