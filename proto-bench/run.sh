# engine path loops secs isolates size
docker run --rm --network container:proto-up --cpuset-cpus 0-1 --ulimit nofile=65536:65536 -e DOX_ENGINE=$1 dox-client-proto /app/bin/load http://127.0.0.1:8080/$2 $3 $4 $5 $6 2>&1 | tail -4
