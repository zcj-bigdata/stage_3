#!/usr/bin/env bash
# Runs a measurement tool of the search service from the repository root.
#   deploy/search-tool.sh GatewayLoad  --run-id A-3n-r1 --design A --gateway http://10.0.0.10:8080 --rate 40 --duration 120
#   deploy/search-tool.sh RoutingWatch --run-id A-fault-r1 --consul http://10.0.0.10:8500 --gateway-ops http://10.0.0.10:8081
set -euo pipefail
TOOL="${1:?tool: GatewayLoad | RoutingWatch}"
shift
cd "$(dirname "$0")/.."
exec java -cp search-service/target/search-service-1.0.0.jar "com.zcj.search.tools.${TOOL}" "$@"
