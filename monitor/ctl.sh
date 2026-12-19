#!/usr/bin/env bash
# Optional systemd --user helper for agent-pool-monitor
set -euo pipefail
SERVICE="${AGENT_POOL_MONITOR_SERVICE:-agent-pool-monitor.service}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

case "${1:-status}" in
  start|stop|restart)
    systemctl --user "$1" "$SERVICE"
    systemctl --user is-active "$SERVICE" || true
    ;;
  status)
    systemctl --user status "$SERVICE" --no-pager
    ;;
  logs)
    tail -n 50 "$SCRIPT_DIR/monitor.log"
    ;;
  *)
    echo "usage: $0 start|stop|restart|status|logs"
    exit 2
    ;;
esac
