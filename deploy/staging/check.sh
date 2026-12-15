#!/bin/bash
# Состояние сбора на хосте: счётчики, свежесть, покрытие вселенной и миграции.
# Значения секретов не печатаются.
set -euo pipefail

SECRETS="${TCE_SECRETS:-/etc/transaq-clickhouse-exporter.env}"
EXPORT_ENV="${TCE_EXPORT_ENV:-/etc/transaq-clickhouse-exporter.export.env}"

[ -r "$SECRETS" ] || { echo "FAIL: нет $SECRETS" >&2; exit 1; }
[ -r "$EXPORT_ENV" ] || { echo "FAIL: нет $EXPORT_ENV — сначала make deploy-staging-env" >&2; exit 1; }

env_value() {
    [ -r "$1" ] || { echo ""; return; }
    grep -E "^${2}=" "$1" | head -1 | cut -d= -f2- | tr -d '"' || true
}

dsn=$(env_value "$SECRETS" CLICKHOUSE_URL)
user_part=${dsn#*://}
ch_user=${user_part%%:*}
rest=${user_part#*:}
ch_pass=${rest%%@*}

query() {
    clickhouse-client --user "$ch_user" --password "$ch_pass" --query "$1"
}

securities=$(query "SELECT count() FROM transaq_securities FINAL")
trades=$(query "SELECT count() FROM transaq_trades FINAL")
last_trade=$(query "SELECT ifNull(toString(max(time)), '') FROM transaq_trades")
last_minute=$(query "SELECT ifNull(toString(max(minute)), '') FROM transaq_net_flows" 2>/dev/null || true)
boards=$(env_value "$EXPORT_ENV" EXPORT_SEC_BOARDS)
universe_file=$(env_value "$EXPORT_ENV" EXPORT_UNIVERSE_FILE)
[ -n "$universe_file" ] || universe_file="/etc/transaq-clickhouse-exporter/universe-imoex-ofz.txt"

echo "transaq_securities: $securities строк" >&2
echo "transaq_trades: $trades строк, последняя сделка: ${last_trade:-нет}" >&2
echo "transaq_net_flows: последняя минута: ${last_minute:-нет}" >&2
echo "EXPORT_SEC_BOARDS: ${boards:-?}" >&2

history_count=$(query "SELECT count() FROM transaq_securities_info_history" 2>/dev/null || true)
history_loaded=$(query "SELECT ifNull(toString(max(loaded_at)), '') FROM transaq_securities_info_history" 2>/dev/null || true)
if [ -n "$history_count" ]; then
    echo "transaq_securities_info_history: $history_count строк, загружено: ${history_loaded:-нет}" >&2
else
    echo "transaq_securities_info_history: таблицы нет" >&2
fi
currency_filled=$(query "SELECT countIf(currency != '') FROM transaq_securities FINAL" 2>/dev/null || true)
if [ -n "$currency_filled" ]; then
    echo "transaq_securities.currency заполнено: $currency_filled строк" >&2
fi

echo "transaq_trades по доскам за 7 дней:" >&2
query "SELECT board, count() AS trades, uniqExact(trimBoth(toString(sec_code))) AS codes, ifNull(toString(max(time)), '') AS last_trade FROM transaq_trades WHERE time >= today() - 7 GROUP BY board ORDER BY board FORMAT TabSeparated" >&2 || true

echo "transaq_candles по периодам за 10 дней:" >&2
query "SELECT period, count() AS rows, uniqExact(trimBoth(toString(sec_code))) AS codes, countIf(volume > 0) AS traded_rows, ifNull(toString(max(date)), '') AS last_date FROM transaq_candles FINAL WHERE date >= today() - 10 GROUP BY period ORDER BY period FORMAT TabSeparated" >&2 || true
daily_enabled=$(env_value "$EXPORT_ENV" EXPORT_DAILY_HISTORY | tr '[:upper:]' '[:lower:]')
case "$daily_enabled" in
    true|1|yes|on|t) echo "Дневная история: включена" >&2 ;;
    *) echo "Дневная история: выключена" >&2 ;;
esac

if [ ! -r "$universe_file" ]; then
    echo "FAIL: нет файла вселенной $universe_file" >&2
    exit 1
fi
universe_count=$(grep -vE '^[[:space:]]*($|#)' "$universe_file" | sed -E 's/[[:space:]]+//g' | sort -u | wc -l | tr -d ' ')
universe_mtime=$(stat -c '%y' "$universe_file" 2>/dev/null || date)
universe_mtime_epoch=$(stat -c '%Y' "$universe_file" 2>/dev/null || echo 0)
echo "universe-файл: $universe_file, кодов: $universe_count, mtime: $universe_mtime" >&2
age_sec=$(( $(date +%s) - universe_mtime_epoch ))
if [ "$universe_mtime_epoch" -gt 0 ] && [ "$age_sec" -gt 345600 ]; then
    echo "WARN: universe-файл не обновлялся более 4 суток — проверьте transaq-universe.timer/service" >&2
fi

catalog=$(query "SELECT DISTINCT trimBoth(toString(seccode)) FROM transaq_securities FINAL ORDER BY 1")
missing=$(comm -23 \
    <(grep -vE '^[[:space:]]*($|#)' "$universe_file" | sed -E 's/[[:space:]]+//g' | sort -u) \
    <(printf '%s\n' "$catalog" | sort -u) || true)
if [ -n "$missing" ]; then
    echo "WARN: кодов вселенной пока нет в transaq_securities (снимок каталога мог отстать от файла):" >&2
    printf '%s\n' "$missing" >&2
else
    echo "OK   все коды вселенной есть в transaq_securities" >&2
fi
