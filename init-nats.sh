N="nats --server=$NATS_DSN"
TTL="1d"

$N stream add lecture-events --subjects "lecture.*" --defaults --max-age $TTL
$N kv add lecture-info --ttl $TTL
$N object add lecture-files --ttl $TTL
