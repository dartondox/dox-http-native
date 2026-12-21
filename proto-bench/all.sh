round() { for c in "small 1 4 1 103" "small 64 4 2 103" "small 512 4 2 103" "64k 64 4 2 65536" "1m 16 4 2 1048576"; do set -- $c; for e in $ORDER; do echo "$1 c=$2 $e: $(bash /private/tmp/claude-501/s/566040135909/scratchpad/bench/run.sh $e $1 $2 $3 $4 $5)"; done; done; }
echo R1; ORDER="rust rustfix dart" round; sleep 30; echo R2; ORDER="dart rustfix rust" round
