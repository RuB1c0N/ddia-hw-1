set -euo pipefail

for attempt in {1..40}; do
    if hdfs dfsadmin -report -live | grep 'Live datanodes (3)'; then
        break
    fi
    if [ "$attempt" = 40 ]; then
        exit 1
    fi
    sleep 2
done

hdfs dfsadmin -safemode wait
if ! hdfs dfs -test -e /events.csv; then
    python /job/generate.py > /tmp/events.csv
    hdfs dfs -put -f /tmp/events.csv /events.csv
    rm /tmp/events.csv
fi
hdfs dfs -ls /events.csv
