#!/bin/bash
# Container health check without curl: one HTTP/1.0 request over bash's /dev/tcp.
# Dropwizard answers 200 only when every registered health check passes.
set -euo pipefail
port="${HTTP_PORT:-8080}"
exec 3<>"/dev/tcp/127.0.0.1/${port}"
printf 'GET /admin/healthcheck HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
read -r -t 5 status_line <&3
[[ "$status_line" == *" 200 "* ]]
