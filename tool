#!/usr/bin/env bash

set -e
set -x

source vars.env
source deployment.env

PROTO_CPP_OUT=proto.gen/cpp
AZ_DISCOVERY_IP_PATH=az-discovery-ip.tmp.txt

DOCKER_LABEL=cbdp

declare -A CMD_SKIP

Panic () {
  printf '%s\n' "$1"
  exit 1
}

Deps () {
  [ -n "$DEPS" ]
  return "$?"
}

Spare () {
  [ -n "$SPARE" ]
  return "$?"
}

Skip () {
  local name=${1##tool:}
  [ -z "${CMD_SKIP[$name]}" ] || return 0
  CMD_SKIP[$name]=1
  return 1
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

tool:builder-build () {
  docker build --label "$DOCKER_LABEL" -t cbdp_builder --target builder .
}

tool:builder-run () {
  tool:builder-build
  docker run \
    --label "$DOCKER_LABEL" \
    --user "$(id -u):$(id -g)" \
    --mount "type=bind,source=.,target=/cbdp/" \
    cbdp_builder \
    "$@"
}

# Compile protobuf

tool:proto-gen-inner () {
  mkdir -p proto.gen/cpp
  protoc "--cpp_out=$PROTO_CPP_OUT" main.proto

  # NOTE: Hack to get rid of protobuf wrong version error, when trying to use
  # clangd as LSP, with a slightly different version of protobuf.
  sed -i -e '1,20s*#error*// \0*' $PROTO_CPP_OUT/*.h
}

tool:proto-gen () {
  tool:builder-run ./tool proto-gen-inner
}

# Build executables

tool:executables-build-inner () {
  tool:proto-gen-inner
  
  mkdir -p target
  CXX node.cpp $PROTO_CPP_OUT/*.cc -o target/node
  CXX discovery.cpp $PROTO_CPP_OUT/*.cc -o target/discovery
  CXX helper.cpp $PROTO_CPP_OUT/*.cc -o target/helper
}

tool:executables-build () {
  Skip "$FUNCNAME" && return 0

  tool:builder-run ./tool executables-build-inner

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

tool:docker-build () {
  Skip "$FUNCNAME" && return 0

  Deps && {
    tool:executables-build
  }

  docker build --label "$DOCKER_LABEL" -t cbdp_node --target node .
  docker build --label "$DOCKER_LABEL" -t cbdp_discovery --target discovery .
  docker build --label "$DOCKER_LABEL" -t cbdp_helper --target helper .
}

tool:docker-killall () {
  Spare && {
    return 0
  }
  
  local to_kill=$( docker ps --filter='label=cbdp' --format=json | jq -r .ID )
  [ -n "$to_kill" ] && {
    docker kill $to_kill
  }
  docker container prune -f --filter label=cbdp
}

tool:docker-exec-node () {
  local node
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

tool:docker-exec-nodes () {
  for node_id in $( _NodeIds ); do
    docker exec "$node_id" "$@"
  done
}

tool:docker-compose () {
  Deps && {
    tool:docker-build
  }
  tool:docker-killall
  _DockerCompose "$@"
}

tool:docker-helper () {
  Deps && {
    tool:docker-build
  }
  docker run -it --network cbdp_nodes --env-file ./vars.env -e 'DISCOVERY_IP=discovery' cbdp_helper "$@"
}

tool:docker-attach () {
  local retry
  while true; do
    case "$1" in
      -r|--retry)
        shift
        retry=1
      ;;
      *)
        break
      ;;
    esac
  done

  while true; do
    docker container attach "$1" || true
    [ -z "$retry" ] && {
      break
    }
  done
}

tool:docker-eyecandy () {
  local sess=docker-eyecandy
  tmux kill-session -t $sess || true
  tmux new-session -t $sess -d

  local idx=0
  for i in $( seq "$NODES_NO" ); do
    [ $idx -gt 0 ] && {
      tmux split-window -t $sess -h
    }
    tmux send-keys -t $sess.$idx "./tool docker-attach --retry project-url-shortener-team-27-node-$i" Enter
    idx=$(( $idx + 1 ))
  done
  tmux select-layout -t $sess even-horizontal
  tmux attach -t $sess
}

# Azure credentials

tool:az-get-container-registry-key () {
  local force
  while true; do
    case "$1" in
      -f|--force)
        shift
        force=1
      ;;
      *)
        break
      ;;
    esac
  done

  [ -n "$force" ] && {
    rm -f "$CONTAINER_REGISTRY_KEY_PATH"
  }

  [ -f "$CONTAINER_REGISTRY_KEY_PATH" ] || {
    # NOTE: Need to declare `key` as local first, and only set it to the result
    # of the subshell afterwards. Otherwise `set -e` doesn't work.
    local key
    key=$( az acr credential show --name "$CONTAINER_REGISTRY_NAME" --resource-group "$RG_NAME" )
    printf %s "$key" > "$CONTAINER_REGISTRY_KEY_PATH"
  }

  # CONTAINER_REGISTRY_USERNAME=$( cat "$CONTAINER_REGISTRY_KEY_PATH" | jq -r '.username' )
  # CONTAINER_REGISTRY_PASSWORD=$( cat "$CONTAINER_REGISTRY_KEY_PATH" | jq -r '.passwords[0].value' )
}

tool:az-container-registry-username () {
  tool:az-get-container-registry-key "$@"
  cat "$CONTAINER_REGISTRY_KEY_PATH" | jq -r '.username'
}

tool:az-container-registry-password () {
  tool:az-get-container-registry-key "$@"
  cat "$CONTAINER_REGISTRY_KEY_PATH" | jq -r '.passwords[0].value'
}

tool:az-storage-account-key () {
  local force
  while true; do
    case "$1" in
      -f|--force)
        shift
        force=1
      ;;
      *)
        break
      ;;
    esac
  done

  [ -n "$force" ] && {
    rm -f "$STORAGE_ACCOUNT_KEY_PATH"
  }

  [ -f "$STORAGE_ACCOUNT_KEY_PATH" ] || {
    az storage account keys list \
      --resource-group $RG_NAME \
      --account-name $STORAGE_ACCOUNT_NAME \
      --query "[0].value" --output tsv \
      > "$STORAGE_ACCOUNT_KEY_PATH"
  }

  cat "$STORAGE_ACCOUNT_KEY_PATH"
}

# Azure deployment

tool:az-discovery-ip () {
  [ "$#" -ge 1 ] && {
    printf %s "$1" > "$AZ_DISCOVERY_IP_PATH"
    shift
  }
  
  [ -f "$AZ_DISCOVERY_IP_PATH" ] || {
    Panic "Discovery IP not generated yet..."
  }

  cat "$AZ_DISCOVERY_IP_PATH"
}

tool:gen-az-container-args () {
  [ -z "$AZ_CONTAINER_ARGS" ] || return 0

  tool:az-get-container-registry-key

  AZ_CONTAINER_ARGS=(
    -g $RG_NAME
    --restart-policy Always
    --registry-username $( tool:az-container-registry-username )
    --registry-password $( tool:az-container-registry-password )
    --azure-file-volume-account-name $STORAGE_ACCOUNT_NAME
    --azure-file-volume-account-key $( tool:az-storage-account-key )
  )
}

tool:gen-env-vars () {
  [ -z "$ENV_VARS" ] || return 0

  ENV_VARS=()
  for env_var in $( cat vars.env ); do
    [ -z "$env_var" ] && {
      continue
    }
    ENV_VARS+=( "$env_var" )
  done
}

tool:az-create-storage-account () {
  az storage account create \
    --resource-group $RG_NAME \
    --name $STORAGE_ACCOUNT_NAME \
    --sku Standard_LRS
}

tool:az-create-resource-group () {
  az group create \
    --name $RG_NAME \
    --location $RG_LOCATION
}

tool:az-create-container-registry () {
  az acr create \
    --name $CONTAINER_REGISTRY_NAME \
    --resource-group $RG_NAME \
    --sku standard \
    --admin-enabled true
}

tool:az-push () {
  Skip "$FUNCNAME" && return 0
  
  Deps && {
    tool:docker-build
  }

  az acr login --name "$CONTAINER_REGISTRY_NAME"
  
  # Push your local containers to the registry
  docker tag cbdp_node "$CONTAINER_REGISTRY_NAME.azurecr.io"/cbdp_node
  docker push "$CONTAINER_REGISTRY_NAME.azurecr.io"/cbdp_node
  docker tag cbdp_discovery "$CONTAINER_REGISTRY_NAME.azurecr.io"/cbdp_discovery
  docker push "$CONTAINER_REGISTRY_NAME.azurecr.io"/cbdp_discovery

  # You should now see your images in azure:
  az acr repository list --name "$CONTAINER_REGISTRY_NAME" --resource-group "$RG_NAME"
}

tool:az-attach () {
  local retry
  while true; do
    case "$1" in
      -r|--retry)
        shift
        retry=1
      ;;
      *)
        break
      ;;
    esac
  done

  while true; do
    az container attach --resource-group $RG_NAME --name "$1"
    [ -z "$retry" ] && {
      break
    }
  done
}

tool:az-logs () {
  az container logs -g $RG_NAME --name "$1"
}

tool:az-container-names () {
  az container list -g "$RG_NAME" | jq -r '.[].name'
}

tool:az-public-ip-names () {
  az network public-ip list -g "$RG_NAME" | jq -r '.[].name'
}

tool:az-killall () {
  local containers
  containers=$( tool:az-container-names )

  local filter
  while true; do
    case "$1" in
      -f|--filter)
        shift;
        filter="$1"; shift
      ;;
      *)
        break
      ;;
    esac
  done

  [ -n "$filter" ] && {
    containers=$( printf %s "$containers" | grep "$filter" || true )
  }
  
  local pids=()
  for name in $( printf %s "$containers" ); do
    {
      az container delete -g "$RG_NAME" -y --name "$name" || true
    } &
    pids+=($!)
  done
  wait "${pids[@]}"
}

tool:az-deploy-discovery () {
  Deps && {
    tool:az-push
  }
  tool:gen-az-container-args
  tool:gen-env-vars

  tool:az-killall --filter discovery

  # Start discovery service
  az storage share create \
    --account-name $STORAGE_ACCOUNT_NAME \
    --account-key $( tool:az-storage-account-key ) \
    --name discovery

  local discovery
  discovery=$(
    az container create \
      "${AZ_CONTAINER_ARGS[@]}" \
      --name discovery \
      --dns-name-label discovery \
      --image "$CONTAINER_REGISTRY_NAME.azurecr.io"/cbdp_discovery \
      -e "${ENV_VARS[@]}" \
      --ports "$DISCOVERY_PORT" "$TCP_PING_PORT" \
      --azure-file-volume-share-name discovery \
      --azure-file-volume-mount-path /data
  )

  # Get discovery IP
  local discovery_ip
  discovery_ip=$( printf %s "$discovery" | jq -r .ipAddress.fqdn )
  tool:az-discovery-ip "$discovery_ip"
}

tool:az-deploy-nodes () {
  Deps && {
    tool:az-push
  }
  tool:gen-az-container-args
  tool:gen-env-vars

  tool:az-killall --filter node

  # Start nodes
  local pids=()
  for i in $( seq "$NODES_NO" ); do
    local node_name=node-$i

    az storage share create \
      --account-name $STORAGE_ACCOUNT_NAME \
      --account-key $( tool:az-storage-account-key ) \
      --name $node_name

    az container create \
      "${AZ_CONTAINER_ARGS[@]}" \
      --name $node_name \
      --dns-name-label $node_name \
      --image $CONTAINER_REGISTRY_NAME.azurecr.io/cbdp_node \
      --ports "$NODE_PORT" "$API_PORT" "$TCP_PING_PORT" \
      -e "${ENV_VARS[@]}" "DISCOVERY_IP=$( tool:az-discovery-ip )" "NODE_IP_OVERRIDE=$node_name.northeurope.azurecontainer.io" \
      --azure-file-volume-mount-path /data \
      --azure-file-volume-share-name "$node_name" \
      &
    pids+=($!)
  done
  wait "${pids[@]}"
}

tool:az-deploy () {
  tool:az-deploy-discovery
  tool:az-deploy-nodes
}

tool:az-helper () {
  Deps && {
    tool:docker-build
  }
  docker run -it --env-file ./vars.env -e "DISCOVERY_IP=$( tool:az-discovery-ip )" cbdp_helper "$@"
}

tool:az-exec () {
  local containers
  containers=$( tool:az-container-names )

  local filter
  while true; do
    case "$1" in
      -f|--filter)
        shift;
        filter="$1"; shift
      ;;
      *)
        break
      ;;
    esac
  done

  [ -n "$filter" ] && {
    containers=$( printf %s "$containers" | grep "$filter" || true )
  }

  local cmd=$( printf '%q ' "$@" )
  for name in $( printf %s "$containers" ); do
    az container exec -g "$RG_NAME" -n "$name" --exec-command "$cmd"
  done
}

tool:az-eyecandy () {
  local sess=az-eyecandy
  tmux kill-session -t $sess || true
  tmux new-session -t $sess -d

  local idx=0
  for i in $( seq "$NODES_NO" ); do
    [ $idx -gt 0 ] && {
      tmux split-window -t $sess -h
    }
    tmux send-keys -t $sess.$idx "./tool az-attach --retry node-$i" Enter
    idx=$(( $idx + 1 ))
  done
  tmux select-layout -t $sess even-horizontal
  tmux attach -t $sess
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
      -s|--skip)
        shift
        CMD_SKIP["$1"]=1; shift
      ;;
      --spare)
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
  "tool:$action" "$@"

  # Panic "Unknown command '$action'"
}

Main "$@"
