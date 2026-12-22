D=/private/tmp/claude-501/s/566040135909/scratchpad/bench
T=https://127.0.0.1:8443; P=http://127.0.0.1:8080
for c in "$T/small 1 4 1 103" "$T/small 64 4 2 103" "$T/small 512 4 2 103" "$T/64k 64 4 2 65536" "$T/1m 16 4 2 1048576" "$T/close 16 4 2 103" "$P/j.json 64 4 2 65536" "$P/small 64 4 2 103"; do set -- $c; for e in $ORDER; do echo "${1/:\/\/127.0.0.1:*\//:/} c=$2 $e: $(bash $D/run.sh $e $1 $2 $3 $4 $5)"; done; done
