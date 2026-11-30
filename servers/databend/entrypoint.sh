#!/bin/bash
# The image's /bootstrap.sh with three changes for a testing run:
#  - the container exits when databend-query exits (bootstrap.sh waits for all its
#    processes, so a crashed query server left a running container that docker never
#    restarted); with `--restart always` docker restarts it, which Collider's
#    MySQL-protocol adapter waits for after a crash
#  - smaller file logs: without an enterprise license every query logs a "License
#    validation FAILED" alert at ERROR and at WARN, and the meta service logs every
#    raft entry at INFO (about 1 GB in four minutes of probing between them); the query
#    log keeps ERROR (panics are logged there), the meta log WARN, each at most
#    4 files of 256 MB
# Everything else is as bootstrap.sh does it without QUERY_DEFAULT_PASSWORD: user root
# without a password, fs storage under /var/lib/databend.
set -e
mkdir -p /var/log/databend /var/lib/databend/meta /var/lib/databend/query
databend-meta --log-file-dir /var/log/databend --log-file-level WARN --log-file-limit 4 \
    --log-file-max-size 268435456 --log-stderr-level WARN \
    --raft-dir /var/lib/databend/meta --single >/tmp/std-meta.log 2>&1 &
sleep 2
sed 's/^level = "INFO"/level = "ERROR"/' /etc/databend/query_config_spec.toml > /etc/databend/query.toml
cat >> /etc/databend/query.toml <<EOF
[[query.users]]
name = "root"
auth_type = "no_password"

[storage]
type = "fs"

[storage.fs]
data_path = "/var/lib/databend/query"
EOF
exec databend-query -c /etc/databend/query.toml --log-file-limit 4 --log-file-max-size 268435456
