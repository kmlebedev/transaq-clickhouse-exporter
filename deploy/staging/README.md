# Деплой `transaq-clickhouse-exporter` на `palmshell`

> **Штатный деплой** выполняется через Ansible из репозитория `rosstat-infra`:
> `ansible-playbook -i ansible/inventory.yml ansible/site.yml` (роль `transaq_exporter`,
> бинари из закреплённого GitHub Release с проверкой sha256). Цели `make deploy-staging*`
> ниже устарели и оставлены для ручных/диагностических сценариев; `make rollback-staging`
> и `deploy-staging-check` по-прежнему полезны для отката и проверки состояния.

Экспортёр — обычный linux/amd64-бинарник без CGO. По умолчанию он подключается
к TRANSAQ напрямую native-клиентом (`TRANSAQ_BACKEND=native`) и пишет ленту
сделок в ClickHouse; legacy-режим `TRANSAQ_BACKEND=grpc` говорит с
`txmlconnector-server` (DLL под Wine, порт 50051). Деплой ставит бинарь,
systemd-юнит и файл несекретных фильтров; секреты создаёт владелец один раз и
деплой их не трогает.

## Что где лежит

| Путь | Что |
|---|---|
| `/root/bin/transaq-clickhouse-exporter` | бинарник, запускает systemd |
| `/root/bin/transaq-clickhouse-exporter.bak` | предыдущая версия для `rollback-staging` |
| `/root/bin/transaq-universe` | генератор вселенной подписки из MOEX ISS |
| `/root/bin/transaq-universe.bak` | предыдущая версия генератора |
| `/etc/systemd/system/transaq-clickhouse-exporter.service` | юнит экспортёра |
| `/etc/systemd/system/transaq-universe.service` | oneshot-обновление вселенной |
| `/etc/systemd/system/transaq-universe.timer` | таймер обновления (будни 23:55 МСК) |
| `/etc/transaq-clickhouse-exporter.env` | **секреты, создаёт владелец** (600), деплой не пишет |
| `/etc/transaq-clickhouse-exporter.export.env` | **фильтры подписки**, ставит `deploy-staging-env` (600) |
| `/etc/transaq-clickhouse-exporter/universe-imoex-ofz.txt` | текущая вселенная кодов, обновляется таймером |

## Одноразово: секреты

```bash
ssh palmshell 'install -m 600 /dev/null /etc/transaq-clickhouse-exporter.env'
# затем вписать в файл (значения задаёт владелец, в git и в чат они не попадают):
#   TC_LOGIN=<логин Transaq>
#   TC_PASSWORD=<пароль>
#   CLICKHOUSE_URL=clickhouse://<user>:<password>@127.0.0.1:9000/default
```

`TRANSAQ_BACKEND`, `TC_HOST`, `TC_PORT`, `TC_TARGET`, фильтры и `LOG_LEVEL` —
не секреты, они приезжают из `exporter.export.env.in` при деплое. `TC_TARGET`
нужен только для `TRANSAQ_BACKEND=grpc`.

## Порядок

```bash
make universe-refresh    # пересобрать локальный снимок из MOEX ISS
make universe-check      # локальный снимок не устарел? (exit 1, если ISS разошёлся)
make deploy-staging      # precheck → бинарь → env → universe/таймер → юнит → restart → smoke
make deploy-staging-check # счётчики, свежесть ленты, доски, миграции и покрытие вселенной
make deploy-staging-status
make deploy-staging-logs
make rollback-staging    # вернуть .bak и перезапустить
```

`deploy-staging` падает, если:

- на хосте нет root;
- для `native` нет TCP до `TC_HOST:TC_PORT`, а для `grpc` не active
  `txmlconnector-server.service` или не слушается `:50051`;
- нет файла секретов, у него права не `600`, пустой `TC_LOGIN`/`TC_PASSWORD`/`CLICKHOUSE_URL`;
- ClickHouse не принимает `CLICKHOUSE_URL`;
- после рестарта в журнале за 3 минуты нет `TRANSAQ subscriptions restored`.

## Вселенная подписки

`universe-imoex-ofz.txt` — строгий список кодов (по одному на строку), который
собирается из MOEX ISS по обороту текущей сессии:

- **акции**: constituents IMOEX ∪ топ-50 акций TQBR (`SECTYPE` 1/2, `STATUS=A`);
  для границ top-N действует гистерезис: код из прошлого файла удерживается,
  пока он в пределах 1.5× лимита (меньше шума и выпадений из ленты);
- **индексные фьючерсы**: MIX, RTS, MXI — по два ближайших квартальных
  контракта + вечный IMOEXF;
- **прочие фьючерсы**: топ-20 ASSETCODE FORTS по обороту (без MIX/RTS/MXI/IMOEX),
  до двух ближайших живых контрактов на актив; спреды и истёкшие отбрасываются;
- **фонды денежного рынка**: топ-10 рублёвых БПИФ TQBR по обороту (по названию,
  без юаневых/золотых/валютных);
- **облигации**: все активные TQOB (ОФЗ), топ-100 активных TQCB по обороту,
  топ-20 активных TQOY по обороту (включая юаневые ОФЗ).

Доски подписки — `EXPORT_SEC_BOARDS=TQBR,TQCB,TQOB,TQOY,FUT`. В env задан
`EXPORT_UNIVERSE_FILE=/etc/transaq-clickhouse-exporter/universe-imoex-ofz.txt`;
литеральный список в `EXPORT_ALL_TRADES` не используется. Экспортёр читает файл
заново перед каждым открытием сессии, поэтому новый список применяется после
реконнекта (или рестарта) без ручного деплоя env.

Обновление файла на хосте автономно:

- systemd-таймер `transaq-universe.timer` запускает `transaq-universe.service`
  по будням в 23:55 МСК после вечерней сессии (`OnCalendar` закреплён на
  `Europe/Moscow`); если набор кодов изменился, сервис через маркер
  `/run/transaq-universe-changed` делает
  `systemctl try-restart transaq-clickhouse-exporter.service`, чтобы новый
  список применился в конце сессии; при неизменном наборе рестарта нет;
  `make deploy-staging` включает таймер и запускает сервис для проверки;
  ручной запуск `transaq-universe.service` днём безопасен, пока список не
  изменился (при изменении он перезапустит экспортёр — делайте это вне
  торговой сессии);
- `transaq-universe` ходит в MOEX ISS с встроенными публичными корнями
  Минцифры (системное хранилище palmshell не доверяет цепочке ISS; один из
  промежуточных сертификатов действует до 2027-03-06 — при ротации добавить
  новый в `cmd/universe/certs/` или через `MOEX_CA_BUNDLE`), делает до трёх
  попыток на запрос и пишет файл атомарно (временный файл + rename); при ошибке
  сети/разбора/пустой выборке прежний файл сохраняется, экспортёр продолжает
  работать со старым списком;
- `make universe-refresh` обновляет локальный снимок в репозитории и печатает
  добавленные/убывшие коды; `make universe-check` проверяет актуальность снимка;
  `make deploy-staging-check` читает файл на хосте, сверяет коды с
  `transaq_securities` и печатает состояние таблиц/досок;
- откат `make rollback-staging` возвращает прежний бинарь экспортёра, который
  читает литеральный fallback из `EXPORT_ALL_TRADES` (он остаётся в env вместе
  с `EXPORT_UNIVERSE_FILE`); файл на хосте продолжает обновляться таймером, но
  старый бинарь его не читает — список в откате заморожен на снимке деплоя;
- устаревший список не даёт ошибки: пропущенный инструмент просто не
  подписывается и не попадает в ленту; после изменения ликвидности или
  экспирации фьючерсов таймер обновит список в ближайший будний вечер.

`EXPORT_SEC_CODES` намеренно пуст: котировки не подписываются (L2 вне scope
пункта `ofz-market/1.5`). `EXPORT_SEC_INFO_NAMES=ALL` оставлен, потому что
`transaq_securities_info` — вход импортёра `ofz_issue_analytics` в проекте
`clickhouse-import-rosstat`.

Дневная история (`EXPORT_DAILY_HISTORY=true`, `EXPORT_DAILY_HISTORY_COUNT=3`)
идёт по всем активным бумагам `EXPORT_SEC_BOARDS` (не только по вселенной
сделок) через нативный `gethistorydata` с `period=86400` без подписки на
`quotations`. Пишутся все свечи завершённых дней (строго раньше сегодняшней
даты по Москве) с `volume > 0`, каждый ответ сразу; так у неликвидных
облигаций остаётся последняя известная цена. Задание повторяется после смены
даты; журнал содержит `Daily history <дата>: candidates=… ok=… rows=…
latest=… on_latest=… stale_7d=… stale_30d=… no_trades=… gave_up=… elapsed=…`.

Прогон 2026-12-15 15:20 МСК (торговая сессия, полный охват, лимит 4 запроса):
`candidates=4691 ok=4691 rows=8851 latest=2026-12-14 on_latest=3021
stale_7d=719 stale_30d=384 no_trades=690 gave_up=0 elapsed=22m12s`, ошибок
`gethistorydata` нет. 671 бумага (≈430 TQCB: структурные ноты, СФО; ≈220
дальних фьючерсов) отдаёт пустую серию — ни разу не торговалась; такая серия
считается ответом и запрашивается раз в день (до исправления она повторялась
5 циклов и добавляла 27 минут и ~3350 запросов). `receive_ack_ms` p99 ~0.50 с
без изменений; `feed_recv_ms` p99 в отдельные минуты загрузки поднимался до
2.5–6.8 с (норма ~1.16 с) — плановый запуск в 00:00 МСК торговлю не задевает,
но переоткрытие сессии днём даёт такую же нагрузку.

На staging включён `EXPORT_LATENCY_TRACE=true`: раз в минуту при наличии сделок
в журнал пишется `LATENCY live_trades` с p50/p95/p99/max для задержек
`feed_recv_ms`, `recv_enqueue_ms`, `receive_ack_ms`, `enqueue_ack_ms`.
`SIGHUP` повторяет дневную загрузку в текущей сессии без переподключения.
`deploy/staging/latency-experiment.sh` снимает окна baseline → SIGHUP-нагрузка →
после нагрузки в торговую сессию; отчёт по умолчанию
`/root/transaq-latency-report.txt`. `deploy-staging-check` показывает покрытие
`transaq_candles` по периодам.

Живой прогон на staging 2026-12-15 (основная сессия, 316 кандидатов,
`count=3`, лимит 4 запроса, `EXPORT_LATENCY_TRACE=true`):

- baseline 11:04–11:08 МСК: `receive_ack_ms` p50 ~0.29 с, p95 ~0.48 с,
  p99 ~0.50 с; `feed_recv_ms` p50 ~0.65 с, p95 ~1.10 с, p99 ~1.17 с;
- нагрузка по `SIGHUP` 11:08:46–11:10:06 (80 с, 314/316 загружено): полное
  окно 11:09 МСК — `receive_ack_ms` p50 0.293 с, p95 0.494 с, p99 0.503 с,
  max 0.503 с; `feed_recv_ms` p50 0.670 с, p95 1.107 с, p99 1.177 с,
  max 1.279 с;
- после нагрузки 11:12–11:16 МСК: `receive_ack_ms` p99 0.497–0.508 с;
  `feed_recv_ms` p99 1.158–1.196 с.
- сессия не переподключалась (тот же PID), окно сделок непрерывное, дублей
  ключей `(board, sec_code, trade_no)` — 0. Существенного влияния на задержку
  live-сделок в этом прогоне нет; на проде замер ещё не выполнялся.
  `feed_recv_ms` включает секундную точность биржевого времени и смещение часов,
  поэтому для сравнения окон важна разница, а не абсолют.

L2-стакан в шаблоне выключен: `EXPORT_ORDERBOOK_CODES` пуст. Для включения
задайте `EXPORT_ORDERBOOK_CODES=ALL` (все активные бумаги досок из
`EXPORT_SEC_BOARDS`; для исследования облигаций `EXPORT_SEC_BOARDS` должен быть
ровно set `TQCB,TQOB,TQOY`, порядок не важен, дубли дедуплицируются, пустые
записи отвергаются) или список `BOARD:SECCODE` через запятую, либо
board-aware `EXPORT_ORDERBOOK_UNIVERSE_FILE` (по строке `BOARD:SECCODE`);
одновременно два источника задавать нельзя — это ошибка конфигурации. Пустое
значение — стакан выключен. Подписка `<quotes>` идёт через `native.Subscription`
(mask `0x02`) батчами по 500; legacy gRPC XML читает только первый блок
`<quotes>`/`<quotations>` в команде, поэтому legacy-провайдер шлёт одну команду
на символ (а `alltrades` — батчами по 500); ошибка батча/команды завершает
сессию и не примется за полный `ALL`. Ошибка первого чтения конфигурации останавливает запуск до
подписки; после успешной загрузки ошибка перечитывания на реконнекте сохраняет
последний успешный конфиг.

Процедура включения полного пула L2 (до `ALL`):

1. **Малый явный список и замер.** При `EXPORT_SEC_BOARDS=TQCB,TQOB,TQOY`
   задайте явный список `BOARD:SECCODE` (например,
   `EXPORT_ORDERBOOK_CODES=TQCB:SU26238RMFS9,TQOB:SU26238RMFS9`) или
   board-aware `EXPORT_ORDERBOOK_UNIVERSE_FILE`. Замерьте лимит подписок
   брокерского подключения, долю успешных подписок, callbacks/s, память
   in-memory книг, ClickHouse rows/s и bytes/day, gap/reconnect (спека §4.4/§10).
2. **Полный пул.** Только после успешного замера переключите
   `EXPORT_ORDERBOOK_CODES=ALL` (или `ALL` в board-aware файле). `ALL` не
   принимается, если effective `EXPORT_SEC_BOARDS` не ровно set
   `TQCB,TQOB,TQOY`: запуск падает до открытия сессии и любого Subscribe, а
   перед подпиской в журнал пишется
   `TRANSAQ orderbook ALL resolved: boards=... (N) symbols=... catalog=...`.
   Ошибка любого батча логируется с лентой, номером батча и лимитом и
   завершает сессию, не выдавая частичную подписку за полную. Откат — прежний
   конфиг с пустым `EXPORT_ORDERBOOK_CODES` и рестарт.

## Диагностика

Пустая лента при `success=true` — известный режим отказа: у брокерского аккаунта
не включена подписка на рыночные данные. Критерий живой проверки — строки и
свежесть, а не код ответа команды:

```bash
ssh palmshell "clickhouse-client --query \"SELECT count(), max(time) FROM transaq_trades\""
ssh palmshell 'journalctl -u transaq-clickhouse-exporter -n 100 --no-pager | grep -E "TRANSAQ backend|Subscribe|subscriptions|TRANSAQ universe|TRANSAQ"'
ssh palmshell 'systemctl status transaq-universe.timer --no-pager; systemctl list-timers transaq-universe.timer'
ssh palmshell 'journalctl -u transaq-universe.service -n 100 --no-pager'
```

Откат на прежний gRPC-бэкенд: `TRANSAQ_BACKEND=grpc` в
`/etc/transaq-clickhouse-exporter.export.env`, поднять
`txmlconnector-server.service` и перезапустить экспортёр. Прежний бинарник
доступен как `/root/bin/transaq-clickhouse-exporter.bak`.

Вне торговой сессии (10:00–18:50 МСК, будни; вечерняя 19:00–23:50) пустая
лента — штатное состояние.

## Сборка

`make build` — `GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0`. `GOWORK=off`
обязателен: локальный `go.work` подключает соседнее дерево `../txmlconnector`, а
на стенд должен уходить модуль, прибитый в `go.mod`.
