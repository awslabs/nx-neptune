.PHONY: dev install test build run stop clean ui ui-test ui-browser ui-browser-live ui-browser-live-headed ui-browser-live-ai relock

SHELL := /bin/bash

RUNTIME ?= finch

ui:               ## Build frontend into ui/ directory.
	cd ui-src && npm install && npm run build

ui-test:          ## Run frontend unit tests.
	cd ui-src && npm ci && npm test

# Test targets use `npm ci`, so they run exactly the versions in package-lock.json, as CI does.
# `make ui` keeps `npm install`, which updates the lock after a package.json change.

# Browser tests for the built UI with the proxy API faked (see ui-src/ui-tests).
ui-browser:       ## Run browser UI tests (mocked API). Full test titles, not cut to the terminal width.
	cd ui-src && npm ci && npm run build && npx playwright install chromium && PLAYWRIGHT_FORCE_TTY=0 npx playwright test

# Pass extra Playwright options with ARGS, e.g. make ui-browser-live ARGS='-g "Graph sessions"'
UI_LIVE = cd ui-src && npm ci && npm run build && npx playwright install chromium && PLAYWRIGHT_FORCE_TTY=0 npx playwright test -c playwright.live.config.ts

ui-browser-live:  ## Run live browser tests against real AWS (creates and deletes graphs). See ui-src/README.md.
	$(UI_LIVE) $(ARGS)

ui-browser-live-headed: ## Same, with a visible browser window so you can watch each click.
	$(UI_LIVE) --headed $(ARGS)

ui-browser-live-ai: export E2E_ASSISTANT = 1
ui-browser-live-ai:  ## Run only the live AI assistant tests (calls Bedrock; one test creates a graph). See ui-src/README.md.
	$(UI_LIVE) assistant-journey $(ARGS)

relock:           ## Rebuild the ui-src lockfile and print a clean version diff.
	@cd ui-src && jq -r '.packages | to_entries[] | select(.key != "") | "\(.key | sub("^node_modules/";""))@\(.value.version)"' package-lock.json 2>/dev/null | sort > /tmp/npm-before.txt || true
	cd ui-src && rm -rf node_modules package-lock.json && npm install
	@cd ui-src && jq -r '.packages | to_entries[] | select(.key != "") | "\(.key | sub("^node_modules/";""))@\(.value.version)"' package-lock.json 2>/dev/null | sort > /tmp/npm-after.txt || true
	@echo "=== dependency version changes ==="; diff /tmp/npm-before.txt /tmp/npm-after.txt || true

dev:              ## Run with auto-reload for development (human-readable logs).
	LOG_FORMAT=text OPEN_BROWSER=true NETWORKX_PUBLIC_CONNECTIVITY=true NETWORKX_DELETION_PROTECTION=false \
	uvicorn nx_neptune_proxy.app:app --reload --no-access-log --host 127.0.0.1 --port 8080

install:          ## Install proxy in editable mode with test deps.
	pip install -e ".[test]"

test: ui           ## Run tests (builds frontend first).
	pytest tests/ -v

build:            ## Build container image.
	$(RUNTIME) build -t nx-neptune-proxy -f Dockerfile ..

run:              ## Run container with AWS credentials from environment.
	$(RUNTIME) run --rm --name nx-neptune-proxy -p 127.0.0.1:8080:8080 \
		-e AWS_ACCESS_KEY_ID \
		-e AWS_SECRET_ACCESS_KEY \
		-e AWS_SESSION_TOKEN \
		-e AWS_DEFAULT_REGION \
		-e CORS_ALLOWED_ORIGINS \
		-e LOG_LEVEL \
		-e NETWORKX_PUBLIC_CONNECTIVITY=true \
		-e NETWORKX_DELETION_PROTECTION=false \
		nx-neptune-proxy

stop:             ## Stop running container.
	@$(RUNTIME) stop nx-neptune-proxy 2>/dev/null || true

clean:            ## Remove container and image.
	@$(RUNTIME) rm nx-neptune-proxy 2>/dev/null || true
	@$(RUNTIME) rmi nx-neptune-proxy 2>/dev/null || true

up:               ## Start proxy + Graph Explorer with compose.
	set -o pipefail; $(RUNTIME) compose up --build --force-recreate -d 2>&1 | { grep -v "nerdctl run" || true; }

up-ge:            ## Start only Graph Explorer.
	set -o pipefail; $(RUNTIME) compose up graph-explorer -d 2>&1 | { grep -v "nerdctl run" || true; }

down:             ## Stop compose services.
	$(RUNTIME) compose down

logs:             ## Tail compose logs.
	$(RUNTIME) compose logs -f
