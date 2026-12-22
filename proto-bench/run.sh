# engine base+path loops secs isolates size
docker run --rm --network container:proto-up --cpuset-cpus 0-1 --ulimit nofile=65536:65536 -v /private/tmp/claude-501/s/566040135909/scratchpad/bench/ca.pem:/ca.pem:ro -e CA=/ca.pem -e H2=$H2 -e DOX_ENGINE=$1 dox-client-proto /app/bin/load $2 $3 $4 $5 $6 2>&1 | tail -4
