# transaq-clickhouse-exporter: сборка и деплой на palmshell (см. deploy/staging/README.md).
SHELL := /bin/bash

BIN              ?= build/transaq-clickhouse-exporter
UNIVERSE_BIN     ?= build/transaq-universe
UNIVERSE         ?= deploy/staging/universe-imoex-ofz.txt
STAGING_HOST     ?= palmshell
STAGING_SSH      ?= ssh
STAGING_SCP      ?= scp
STAGING_BIN_DIR  ?= /root/bin
STAGING_SERVICE  ?= transaq-clickhouse-exporter.service
STAGING_UNIT_PATH  ?= /etc/systemd/system/$(STAGING_SERVICE)
STAGING_SECRETS    ?= /etc/transaq-clickhouse-exporter.env
STAGING_EXPORT_ENV ?= /etc/transaq-clickhouse-exporter.export.env
STAGING_REMOTE_BIN ?= $(STAGING_BIN_DIR)/transaq-clickhouse-exporter
STAGING_UNIT_TMPL  ?= deploy/staging/transaq-clickhouse-exporter.service
STAGING_ENV_TMPL   ?= deploy/staging/exporter.export.env.in
STAGING_PRECHECK   ?= deploy/staging/precheck.sh
STAGING_CHECK      ?= deploy/staging/check.sh
STAGING_UNIVERSE_BIN         ?= $(STAGING_BIN_DIR)/transaq-universe
STAGING_UNIVERSE_DIR         ?= /etc/transaq-clickhouse-exporter
STAGING_UNIVERSE_FILE        ?= $(STAGING_UNIVERSE_DIR)/universe-imoex-ofz.txt
STAGING_UNIVERSE_SERVICE     ?= transaq-universe.service
STAGING_UNIVERSE_TIMER       ?= transaq-universe.timer
STAGING_UNIVERSE_SERVICE_TMPL ?= deploy/staging/transaq-universe.service
STAGING_UNIVERSE_TIMER_TMPL   ?= deploy/staging/transaq-universe.timer

.PHONY: all build build-universe test vet universe-refresh universe-check \
	staging-precheck staging-prepare deploy-staging deploy-staging-binary \
	deploy-staging-env deploy-staging-universe deploy-staging-universe-binary \
	deploy-staging-universe-file deploy-staging-universe-unit \
	deploy-staging-universe-refresh deploy-staging-unit deploy-staging-smoke \
	deploy-staging-check deploy-staging-status deploy-staging-logs \
	deploy-staging-restart rollback-staging

all: test vet build

# GOWORK=off: локальный go.work подключает соседнее дерево ../txmlconnector,
# а на стенд должен уходить прибитый в go.mod модуль.
build: build-universe
	@mkdir -p build
	GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-s -w" -o $(BIN) .

build-universe:
	@mkdir -p build
	GOWORK=off GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -ldflags "-s -w" -o $(UNIVERSE_BIN) ./cmd/universe

test:
	GOWORK=off go test -race ./...

vet:
	GOWORK=off go vet ./...

# Вселенная подписки: акции IMOEX + ОФЗ TQOB. Обновлять перед ребалансировкой
# (третья пятница марта/июня/сентября/декабря) и на каждый новый выпуск ОФЗ.
universe-refresh:
	GOWORK=off go run ./cmd/universe -write -out $(UNIVERSE)

universe-check:
	GOWORK=off go run ./cmd/universe -check -out $(UNIVERSE)

staging-precheck:
	@$(STAGING_SSH) $(STAGING_HOST) 'bash -s' < $(STAGING_PRECHECK)

staging-prepare:
	@$(STAGING_SSH) $(STAGING_HOST) 'install -d -m 755 $(STAGING_BIN_DIR)'

deploy-staging-binary: staging-prepare build
	@set -e; \
	local_sum=$$(shasum -a 256 "$(BIN)" | cut -d' ' -f1); \
	remote_sum=$$($(STAGING_SSH) $(STAGING_HOST) 'sha256sum "$(STAGING_REMOTE_BIN)" 2>/dev/null | cut -d" " -f1' || true); \
	if [ "$$local_sum" = "$$remote_sum" ]; then \
		echo "OK   бинарь не изменился ($$local_sum)"; \
	else \
		$(STAGING_SSH) $(STAGING_HOST) 'if [ -f "$(STAGING_REMOTE_BIN)" ]; then cp -f "$(STAGING_REMOTE_BIN)" "$(STAGING_REMOTE_BIN).bak"; fi'; \
		$(STAGING_SCP) "$(BIN)" "$(STAGING_HOST):$(STAGING_REMOTE_BIN).new"; \
		$(STAGING_SSH) $(STAGING_HOST) 'mv "$(STAGING_REMOTE_BIN).new" "$(STAGING_REMOTE_BIN)" && chmod 755 "$(STAGING_REMOTE_BIN)"'; \
		echo "OK   бинарь обновлён"; \
	fi

deploy-staging-env:
	@set -e; \
	test -s "$(UNIVERSE)" || { echo "FAIL: пустой $(UNIVERSE)"; exit 1; }; \
	count=$$(grep -cvE '^[[:space:]]*($$|#)' "$(UNIVERSE)" || true); \
	if [ "$$count" -lt 20 ]; then echo "FAIL: вселенная из $$count кодов — похоже на сбой источника"; exit 1; fi; \
	codes=$$(grep -vE '^[[:space:]]*($$|#)' "$(UNIVERSE)" | paste -sd, -); \
	tmp=$$(mktemp); trap 'rm -f "$$tmp"' EXIT; \
	sed -e "s|__EXPORT_ALL_TRADES__|$$codes|g" "$(STAGING_ENV_TMPL)" > "$$tmp"; \
	grep -q '^EXPORT_UNIVERSE_FILE=' "$$tmp" || { echo "FAIL: в env нет EXPORT_UNIVERSE_FILE"; exit 1; }; \
	if grep -q '__[A-Z_]*__' "$$tmp"; then echo "FAIL: в env остались плейсхолдеры"; exit 1; fi; \
	local_sum=$$(shasum -a 256 "$$tmp" | cut -d' ' -f1); \
	remote_sum=$$($(STAGING_SSH) $(STAGING_HOST) 'sha256sum "$(STAGING_EXPORT_ENV)" 2>/dev/null | cut -d" " -f1' || true); \
	if [ "$$local_sum" = "$$remote_sum" ]; then \
		echo "OK   фильтры экспортёра актуальны ($$count кодов в fallback)"; \
	else \
		$(STAGING_SCP) "$$tmp" "$(STAGING_HOST):$(STAGING_EXPORT_ENV).new"; \
		$(STAGING_SSH) $(STAGING_HOST) 'mv "$(STAGING_EXPORT_ENV).new" "$(STAGING_EXPORT_ENV)" && chmod 600 "$(STAGING_EXPORT_ENV)"'; \
		echo "OK   фильтры экспортёра обновлены ($$count кодов в fallback)"; \
	fi

deploy-staging-universe-binary: staging-prepare build-universe
	@set -e; \
	local_sum=$$(shasum -a 256 "$(UNIVERSE_BIN)" | cut -d' ' -f1); \
	remote_sum=$$($(STAGING_SSH) $(STAGING_HOST) 'sha256sum "$(STAGING_UNIVERSE_BIN)" 2>/dev/null | cut -d" " -f1' || true); \
	if [ "$$local_sum" = "$$remote_sum" ]; then \
		echo "OK   бинарь transaq-universe не изменился ($$local_sum)"; \
	else \
		$(STAGING_SSH) $(STAGING_HOST) 'if [ -f "$(STAGING_UNIVERSE_BIN)" ]; then cp -f "$(STAGING_UNIVERSE_BIN)" "$(STAGING_UNIVERSE_BIN).bak"; fi'; \
		$(STAGING_SCP) "$(UNIVERSE_BIN)" "$(STAGING_HOST):$(STAGING_UNIVERSE_BIN).new"; \
		$(STAGING_SSH) $(STAGING_HOST) 'mv "$(STAGING_UNIVERSE_BIN).new" "$(STAGING_UNIVERSE_BIN)" && chmod 755 "$(STAGING_UNIVERSE_BIN)"'; \
		echo "OK   бинарь transaq-universe обновлён"; \
	fi

deploy-staging-universe-file:
	@set -e; \
	test -s "$(UNIVERSE)" || { echo "FAIL: пустой $(UNIVERSE)"; exit 1; }; \
	count=$$(grep -cvE '^[[:space:]]*($$|#)' "$(UNIVERSE)" || true); \
	if [ "$$count" -lt 20 ]; then echo "FAIL: вселенная из $$count кодов — похоже на сбой источника"; exit 1; fi; \
	if $(STAGING_SSH) $(STAGING_HOST) 'test -s "$(STAGING_UNIVERSE_FILE)"'; then \
		echo "OK   universe-файл на хосте уже есть — не перезаписываем более свежий"; \
	else \
		$(STAGING_SSH) $(STAGING_HOST) 'install -d -m 755 "$(STAGING_UNIVERSE_DIR)"'; \
		$(STAGING_SCP) "$(UNIVERSE)" "$(STAGING_HOST):$(STAGING_UNIVERSE_FILE).new"; \
		$(STAGING_SSH) $(STAGING_HOST) 'chmod 644 "$(STAGING_UNIVERSE_FILE).new" && mv "$(STAGING_UNIVERSE_FILE).new" "$(STAGING_UNIVERSE_FILE)"'; \
		echo "OK   universe-файл установлен ($$count кодов)"; \
	fi

deploy-staging-universe-unit:
	@set -e; \
	tmp=$$(mktemp); trap 'rm -f "$$tmp"' EXIT; \
	sed -e 's|__TCE_UNIVERSE_BIN__|$(STAGING_UNIVERSE_BIN)|g' \
	    -e 's|__TCE_UNIVERSE_FILE__|$(STAGING_UNIVERSE_FILE)|g' \
	    -e 's|__TCE_EXPORTER_SERVICE__|$(STAGING_SERVICE)|g' \
	    "$(STAGING_UNIVERSE_SERVICE_TMPL)" > "$$tmp"; \
	if grep -q '__TCE_[A-Z_]*__' "$$tmp"; then echo "FAIL: в unit остались плейсхолдеры"; exit 1; fi; \
	$(STAGING_SCP) "$$tmp" "$(STAGING_HOST):/etc/systemd/system/$(STAGING_UNIVERSE_SERVICE).new"; \
	$(STAGING_SSH) $(STAGING_HOST) 'mv "/etc/systemd/system/$(STAGING_UNIVERSE_SERVICE).new" "/etc/systemd/system/$(STAGING_UNIVERSE_SERVICE)" && chmod 644 "/etc/systemd/system/$(STAGING_UNIVERSE_SERVICE)"'; \
	sed -e 's|__TCE_UNIVERSE_SERVICE__|$(STAGING_UNIVERSE_SERVICE)|g' \
	    "$(STAGING_UNIVERSE_TIMER_TMPL)" > "$$tmp"; \
	if grep -q '__TCE_[A-Z_]*__' "$$tmp"; then echo "FAIL: в timer остались плейсхолдеры"; exit 1; fi; \
	$(STAGING_SCP) "$$tmp" "$(STAGING_HOST):/etc/systemd/system/$(STAGING_UNIVERSE_TIMER).new"; \
	$(STAGING_SSH) $(STAGING_HOST) 'mv "/etc/systemd/system/$(STAGING_UNIVERSE_TIMER).new" "/etc/systemd/system/$(STAGING_UNIVERSE_TIMER)" && chmod 644 "/etc/systemd/system/$(STAGING_UNIVERSE_TIMER)"'; \
	$(STAGING_SSH) $(STAGING_HOST) 'systemctl daemon-reload && systemctl enable --now "$(STAGING_UNIVERSE_TIMER)"'; \
	echo "OK   $(STAGING_UNIVERSE_TIMER) установлен и включён"

deploy-staging-universe-refresh:
	@$(STAGING_SSH) $(STAGING_HOST) 'systemctl start "$(STAGING_UNIVERSE_SERVICE)" && test -s "$(STAGING_UNIVERSE_FILE)"' || { \
		echo "FAIL: $(STAGING_UNIVERSE_SERVICE) не обновил $(STAGING_UNIVERSE_FILE)"; \
		$(STAGING_SSH) $(STAGING_HOST) 'journalctl -u "$(STAGING_UNIVERSE_SERVICE)" -n 50 --no-pager'; exit 1; }
	@echo "OK   $(STAGING_UNIVERSE_SERVICE): вселенная обновлена на хосте"

deploy-staging-universe: deploy-staging-universe-binary deploy-staging-universe-file \
	deploy-staging-universe-unit

deploy-staging-unit:
	@set -e; \
	tmp=$$(mktemp); trap 'rm -f "$$tmp"' EXIT; \
	sed -e 's|__TCE_BIN_DIR__|$(STAGING_BIN_DIR)|g' \
	    -e 's|__TCE_SECRETS__|$(STAGING_SECRETS)|g' \
	    -e 's|__TCE_EXPORT_ENV__|$(STAGING_EXPORT_ENV)|g' \
	    "$(STAGING_UNIT_TMPL)" > "$$tmp"; \
	$(STAGING_SCP) "$$tmp" "$(STAGING_HOST):$(STAGING_UNIT_PATH).new"; \
	$(STAGING_SSH) $(STAGING_HOST) 'mv "$(STAGING_UNIT_PATH).new" "$(STAGING_UNIT_PATH)" && chmod 644 "$(STAGING_UNIT_PATH)" && systemctl daemon-reload'; \
	echo "OK   unit установлен: $(STAGING_UNIT_PATH)"

deploy-staging: staging-precheck deploy-staging-binary deploy-staging-env deploy-staging-universe deploy-staging-unit
	@$(MAKE) deploy-staging-universe-refresh --no-print-directory || echo "WARN: transaq-universe.service не обновил вселенную — сервис продолжит со старым файлом"
	@$(STAGING_SSH) $(STAGING_HOST) 'systemctl enable "$(STAGING_SERVICE)" && systemctl restart "$(STAGING_SERVICE)"'
	@$(MAKE) deploy-staging-smoke --no-print-directory

# Подписка восстанавливается не мгновенно: сначала connect, затем каталог
# securities и только потом subscribe. Ждём строку в журнале до 3 минут.
# Журнал фильтруется по InvocationID текущего запуска, а не по --since: строку
# ActiveEnterTimestamp с аббревиатурой зоны (EST в день перехода с летнего
# времени) journalctl не разбирает, и smoke падал при живой подписке.
deploy-staging-smoke:
	@$(STAGING_SSH) $(STAGING_HOST) 'systemctl is-active --quiet "$(STAGING_SERVICE)"' || { \
		echo "FAIL: $(STAGING_SERVICE) не active"; \
		$(STAGING_SSH) $(STAGING_HOST) 'journalctl -u "$(STAGING_SERVICE)" -n 50 --no-pager'; exit 1; }
	@ok=0; for i in $$(seq 1 90); do \
		if $(STAGING_SSH) $(STAGING_HOST) 'inv=$$(systemctl show -p InvocationID --value "$(STAGING_SERVICE)"); journalctl _SYSTEMD_INVOCATION_ID="$$inv" --no-pager | grep -q "TRANSAQ subscriptions restored"'; then ok=1; break; fi; \
		sleep 2; \
	done; \
	if [ "$$ok" != "1" ]; then \
		echo "FAIL: в журнале нет «TRANSAQ subscriptions restored» — проверьте TC_LOGIN/TC_PASSWORD и подписку"; \
		$(STAGING_SSH) $(STAGING_HOST) 'journalctl -u "$(STAGING_SERVICE)" -n 50 --no-pager'; exit 1; \
	fi; \
	echo "OK   $(STAGING_SERVICE): active, подписки восстановлены"

# Живое состояние сбора: счётчики, свежесть, покрытие вселенной и миграции.
deploy-staging-check:
	@$(STAGING_SSH) $(STAGING_HOST) 'bash -s' < $(STAGING_CHECK)

deploy-staging-status:
	@$(STAGING_SSH) $(STAGING_HOST) 'systemctl status "$(STAGING_SERVICE)" --no-pager -l | head -25'

deploy-staging-logs:
	@$(STAGING_SSH) $(STAGING_HOST) 'journalctl -u "$(STAGING_SERVICE)" -n 120 --no-pager'

deploy-staging-restart:
	@$(STAGING_SSH) $(STAGING_HOST) 'systemctl restart "$(STAGING_SERVICE)"'
	@$(MAKE) deploy-staging-smoke --no-print-directory

rollback-staging:
	@$(STAGING_SSH) $(STAGING_HOST) 'test -f "$(STAGING_REMOTE_BIN).bak"' || { echo "FAIL: нет $(STAGING_REMOTE_BIN).bak"; exit 1; }
	@$(STAGING_SSH) $(STAGING_HOST) 'cp -f "$(STAGING_REMOTE_BIN).bak" "$(STAGING_REMOTE_BIN)" && chmod 755 "$(STAGING_REMOTE_BIN)" && systemctl restart "$(STAGING_SERVICE)"'
	@$(MAKE) deploy-staging-smoke --no-print-directory
