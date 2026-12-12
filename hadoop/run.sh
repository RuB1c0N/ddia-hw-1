set -euo pipefail

mode=$1
case "$mode" in
    plain) set -- ;;
    combined) set -- -combiner 'python /job/reducer.py' ;;
    *) exit 2 ;;
esac

output="/results/$mode-$(date +%s%N)"
log=$(mktemp)
trap 'rm -f "$log"' EXIT
if ! hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.reduces=1 \
    -input /events.csv -output "$output" \
    -mapper 'python /job/mapper.py' "$@" \
    -reducer 'python /job/reducer.py' > "$log" 2>&1; then
    tail -80 "$log"
    exit 1
fi
grep -E 'Map (input|output) records=|Combine (input|output) records=|Reduce input records=|BadRows=' "$log" | tail -6
hdfs dfs -cat "$output/part-*"
