# shared helpers for the demo scripts (source me)
depth()  { docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages_ready messages_unacknowledged 2>/dev/null \
           | awk '$1=="batches.raw"{printf "ready=%s unacked=%s", $2, $3}'; }
total()  { docker compose exec -T rabbitmq rabbitmqctl -q list_queues name messages 2>/dev/null | awk '$1=="batches.raw"{print $2}'; }
tool()   { docker compose run --rm --no-deps -T ingestor python /scripts/"$@"; }
wait_idle() { while [ "$(total)" != "0" ]; do sleep 1; done; }
