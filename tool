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
  bear --append -- g++ -std=c++20 -g -Wall -fsanitize=address -lprotobuf "$@"
}

_DockerCompose () {
  command -v docker-compose &> /dev/null && {
    docker-compose "$@"
    return "$?"
  }

  docker compose "$@"
  return "$?"
}

_NodeIds () {
  docker ps --filter=ancestor=cbdp_node "$@" --format=json | jq -r .ID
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
  CXX node.cpp $PROTO_CPP_OUT/*.cc -o target/node
  CXX discovery.cpp $PROTO_CPP_OUT/*.cc -o target/discovery
  CXX helper.cpp $PROTO_CPP_OUT/*.cc -o target/helper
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
  [ "$DEPS" ] && {
    ExecutablesBuild
  }

  docker build --label "$DOCKER_LABEL" -t cbdp_node --target node .
  docker build --label "$DOCKER_LABEL" -t cbdp_discovery --target discovery .
  docker build --label "$DOCKER_LABEL" -t cbdp_helper --target helper .
}

DockerKillall () {
  [ "$SPARE" ] && {
    return 0
  }
  
  local to_kill=$( docker ps --filter='label=cbdp' --format=json | jq -r .ID )
  [ -n "$to_kill" ] && {
    docker kill $to_kill
  }
  docker container prune -f --filter label=cbdp
}

DockerExecNode () {
  while true; do
    case "$1" in
      -n|--node)
        shift;
        node="$1"; shift
      ;;
      *)
        break
      ;;
    esac
  done
  
  for node_id in $( _NodeIds "--filter=name=$node" | head -n 1 ); do
    docker exec "$node_id" "$@"
  done
}

DockerExecNodes () {
  for node_id in $( _NodeIds ); do
    docker exec "$node_id" "$@"
  done
}

DockerCompose () {
  [ "$DEPS" ] && {
    DockerBuild
  }
  DockerKillall
  _DockerCompose "$@"
}

Helper () {
  [ "$DEPS" ] && {
    DockerBuild
  }
  docker run -it --network cbdp_nodes --env-file ./vars.env cbdp_helper "$@"
}

Main () {
  DEPS="1"
  SPARE=""
  
  # Parse general args
  while true; do
    case "$1" in
      --deps)
        shift
        DEPS=1
      ;;
      -n|--no-deps)
        shift
        DEPS=""
      ;;
      -s|--spare)
        shift
        SPARE=1
      ;;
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

    docker-exec-node)
      DockerExecNode "$@"
    ;;
    docker-exec-nodes)
      DockerExecNodes "$@"
    ;;

    docker-compose)
      DockerCompose "$@"
    ;;

    helper)
      Helper "$@"
    ;;

    *)
      Panic "Unknown command '$action'"
    ;;
  esac
}

Main "$@"
