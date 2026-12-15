#!/bin/bash
# Замер влияния дневной истории на live-сделки на staging.
# Запускается в торговую сессию: baseline -> SIGHUP (дневная загрузка без
# разрыва сессии) -> после нагрузки. Сырые окна журнала сохраняются в OUT.
set -u
export TZ=Europe/Moscow

SERVICE="${TCE_SERVICE:-transaq-clickhouse-exporter.service}"
OUT="${TCE_LATENCY_REPORT:-/root/transaq-latency-report.txt}"
BASELINE_SECONDS="${TCE_BASELINE_SECONDS:-900}"
LOAD_SECONDS="${TCE_LOAD_SECONDS:-180}"
POST_SECONDS="${TCE_POST_SECONDS:-720}"

capture() {
    local title="$1" since="$2" until="$3"
    {
        echo "=== $title ($since .. $until) ==="
        journalctl -u "$SERVICE" --since "$since" --until "$until" --no-pager 2>/dev/null |
            grep -E 'LATENCY live_trades|Daily history|SIGHUP|subscriptions restored|session stopped|daily gethistorydata' || true
        echo
    } >>"$OUT"
}

: >"$OUT"
start=$(date '+%Y-%m-%d %H:%M:%S')
echo "experiment start=$start baseline=${BASELINE_SECONDS}s load=${LOAD_SECONDS}s post=${POST_SECONDS}s" >>"$OUT"
sleep "$BASELINE_SECONDS"
trigger=$(date '+%Y-%m-%d %H:%M:%S')
capture "BASELINE" "$start" "$trigger"

{
    echo "=== TRIGGER $trigger ==="
    systemctl is-active --quiet "$SERVICE" || echo "service is not active"
    systemctl kill -s HUP "$SERVICE" || echo "SIGHUP failed"
    echo
} >>"$OUT"
sleep "$LOAD_SECONDS"
after_load=$(date '+%Y-%m-%d %H:%M:%S')
capture "LOAD" "$trigger" "$after_load"
sleep "$POST_SECONDS"
end=$(date '+%Y-%m-%d %H:%M:%S')
capture "POST" "$after_load" "$end"
echo "experiment finished=$end output=$OUT" >>"$OUT"
