.ONESHELL:
SHELL := /bin/bash
# With .ONESHELL a recipe is one script, and make only sees the exit status of its
# last command. -e stops at the first failing command, so a failed lint step fails
# the target on GNU make 3.82+ (CI). Older make (macOS 3.81) ignores both settings
# and already stops at the first failing line.
.SHELLFLAGS := -e -c
ENV_PREFIX=$(shell python -c "if __import__('pathlib').Path('.venv/bin/pip').exists(): print('.venv/bin/')")
USING_POETRY=$(shell grep "tool.poetry" pyproject.toml && echo "yes")

.PHONY: help
help:             ## Show the help.
	@echo "Usage: make <target>"
	@echo ""
	@echo "Targets:"
	@fgrep "##" Makefile | fgrep -v fgrep


.PHONY: show
show:             ## Show the current environment.
	@echo "Current environment:"
	@if [ "$(USING_POETRY)" ]; then poetry env info && exit; fi
	@echo "Running using $(ENV_PREFIX)"
	@$(ENV_PREFIX)python -V
	@$(ENV_PREFIX)python -m site

.PHONY: install
install:          ## Install the project for examples.
	@if [ "$(USING_POETRY)" ]; then poetry install && exit; fi
	@echo "Don't forget to run 'make virtualenv' if you got errors."
	$(ENV_PREFIX)pip install -e .[jupyter]

.PHONY: install-dev
install-dev: install          ## Install the project in dev mode.
	@if [ "$(USING_POETRY)" ]; then poetry install && exit; fi
	@echo "Don't forget to run 'make virtualenv' if you got errors."
	$(ENV_PREFIX)pip install -e .[test,developer]


.PHONY: lock
lock:             ## Regenerate lock files from pyproject.toml (fetches latest versions).
	$(ENV_PREFIX)pip-compile pyproject.toml -o requirements.txt --strip-extras --upgrade
	$(ENV_PREFIX)pip-compile pyproject.toml --extra test --extra developer -o requirements-dev.txt --strip-extras --upgrade

.PHONY: lock-check
lock-check:       ## Verify lock files are in sync with pyproject.toml (used by CI).
	$(ENV_PREFIX)pip-compile pyproject.toml -o requirements.txt --strip-extras
	$(ENV_PREFIX)pip-compile pyproject.toml --extra test --extra developer -o requirements-dev.txt --strip-extras

.PHONY: lock-and-test
lock-and-test:    ## Regenerate lock files, install deps, and run tests.
	$(MAKE) lock
	$(ENV_PREFIX)pip install -r requirements-dev.txt
	$(MAKE) test


.PHONY: dist
dist: ## install the distribution
	@echo "Building distribution:"
	$(ENV_PREFIX)pip install -e .
	$(ENV_PREFIX)python -m pip wheel -w dist . --no-deps

.PHONY: fmt
fmt:              ## Format code using black & isort.
	$(ENV_PREFIX)isort nx_neptune/ nx_plugin/
	$(ENV_PREFIX)black nx_neptune/ nx_plugin/ tests/

.PHONY: lint
lint:             ## Run flake8, black, mypy linters.
    ## import imports: plugin imports are available for external use
	$(ENV_PREFIX)flake8 nx_neptune/ nx_plugin/
	$(ENV_PREFIX)black --check nx_neptune/ nx_plugin/
	$(ENV_PREFIX)black --check tests/
	$(ENV_PREFIX)mypy --ignore-missing-imports nx_neptune/ nx_plugin/

.PHONY: proxy-fmt
proxy-fmt:        ## Format proxy module using black & isort.
	$(ENV_PREFIX)isort proxy/src/ proxy/tests/
	$(ENV_PREFIX)black proxy/src/ proxy/tests/

.PHONY: proxy-lint
proxy-lint:       ## Run flake8, black, mypy linters on the proxy module.
	$(ENV_PREFIX)flake8 proxy/src/ proxy/tests/
	$(ENV_PREFIX)black --check proxy/src/ proxy/tests/
	$(ENV_PREFIX)mypy --ignore-missing-imports proxy/src/

.PHONY: proxy-test
proxy-test:       ## Run the proxy module test suite.
	cd proxy && $(if $(ENV_PREFIX),$(CURDIR)/$(ENV_PREFIX))pytest tests/ -v

.PHONY: test
test: lint        ## Run tests and generate coverage report.
	$(ENV_PREFIX)pytest -v --cov-config=.coveragerc --cov=nx_neptune -l --tb=short --maxfail=1 --cov-fail-under=80 tests/
	$(ENV_PREFIX)coverage xml
	$(ENV_PREFIX)coverage html

.PHONY: integ-test
integ-test:       ## Run all integration tests (requires NETWORKX_GRAPH_ID).
	NETWORKX_PUBLIC_CONNECTIVITY=true NETWORKX_DELETION_PROTECTION=false \
	$(ENV_PREFIX)pytest -v -l --tb=short --maxfail=1 integ_test/

.PHONY: integ-test-graph
integ-test-graph: ## Run graph operation integration tests only.
	NETWORKX_PUBLIC_CONNECTIVITY=true NETWORKX_DELETION_PROTECTION=false \
	$(ENV_PREFIX)pytest -v -l --tb=short --maxfail=1 integ_test/graph_operations/

.PHONY: integ-test-session
integ-test-session: ## Run session manager integration tests only.
	NETWORKX_PUBLIC_CONNECTIVITY=true NETWORKX_DELETION_PROTECTION=false \
	$(ENV_PREFIX)pytest -v -l --tb=short --maxfail=1 integ_test/session_manager/

.PHONY: integ-test-graph-session
integ-test-graph-session: ## Run the graph session (4/8 s-NCU) integration test only.
	NETWORKX_PUBLIC_CONNECTIVITY=true NETWORKX_DELETION_PROTECTION=false \
	$(ENV_PREFIX)pytest -v -l --tb=short --maxfail=1 integ_test/session_manager/test_graph_session_import.py

# CloudFormation demo stack. Override on the command line,
# e.g. make cfn-deploy CFN_REGION=us-east-1 CFN_STACK_NAME=my-stack
CFN_STACK_NAME ?= nx-neptune-demo
CFN_REGION ?= us-west-2

.PHONY: cfn-deploy
cfn-deploy:       ## Deploy the CloudFormation stack (default us-west-2) with a locally built wheel.
	./cloudformation-templates/deploy.sh $(CFN_STACK_NAME) $(CFN_REGION) true

.PHONY: cfn-teardown
cfn-teardown:     ## Tear down the CloudFormation stack (default us-west-2) and empty its buckets.
	./cloudformation-templates/teardown.sh $(CFN_STACK_NAME) $(CFN_REGION)

.PHONY: watch
watch:            ## Run tests on every change.
	ls **/**.py | entr $(ENV_PREFIX)pytest -s -vvv -l --tb=long --maxfail=1 tests/

.PHONY: clean
clean:            ## Clean unused files.
	@find ./ -name '*.pyc' -exec rm -f {} \;
	@rm -rf .cache
	@rm -rf .pytest_cache
	@rm -rf .mypy_cache
	@rm -rf build
	@rm -rf dist
	@rm -rf *.egg-info
	@rm -rf htmlcov
	@rm -rf .tox/
	$(ENV_PREFIX)pip freeze -l | grep . && $(ENV_PREFIX)pip uninstall -y -r <($(ENV_PREFIX)pip freeze -l)

.PHONY: virtualenv
virtualenv:       ## Create a virtual environment.
	@if [ "$(USING_POETRY)" ]; then poetry install && exit; fi
	@echo "creating virtualenv ..."
	@rm -rf .venv
	@python3 -m venv .venv
	@./.venv/bin/pip install -U pip
	@echo
	@echo "!!! Please run 'source .venv/bin/activate' to enable the environment !!!"

.PHONY: license-check
license-check:             ## Perform license check on core dependencies
	@echo "license check ..."
	$(ENV_PREFIX)pip install -e . pip-licenses
	$(ENV_PREFIX)pip-licenses

.PHONY: audit
audit:            ## Scan the pinned dependencies for known vulnerabilities.
    # Audits the LOCK FILES rather than the installed environment, so the result
    # is what a user actually gets. `--no-deps` is correct here and not a
    # shortcut: pip-compile has already resolved everything, so every line is
    # pinned, and resolving again would reach the network and could audit a
    # version nobody installs.
	@echo "dependency audit ..."
	$(ENV_PREFIX)pip install "pip-audit>=2.7,<3"
	$(ENV_PREFIX)pip-audit --no-deps --progress-spinner off -r requirements.txt
	$(ENV_PREFIX)pip-audit --no-deps --progress-spinner off -r requirements-dev.txt

.PHONY: secret-scan
secret-scan:      ## Scan the working tree for committed secrets (needs gitleaks).
    # Install with `brew install gitleaks`, or from the releases page. CI pins a
    # version and verifies its checksum; a developer's own install is fine for
    # the same scan.
    #
    # `--redact` so a finding is never printed in full: these logs end up in
    # pull requests and terminals, and repeating a secret is a second
    # disclosure. Run `gitleaks dir . --no-banner` yourself when you need to see
    # the value in order to fix it.
	@command -v gitleaks >/dev/null 2>&1 || { \
		echo "gitleaks not found. Install it with 'brew install gitleaks' or from"; \
		echo "https://github.com/gitleaks/gitleaks/releases, then re-run."; \
		exit 1; \
	}
	@echo "secret scan ..."
	gitleaks dir . --no-banner --redact

.PHONY: clear-notebook-output
clear-notebook-output:             ## Clear notebook output cells
	@echo "Clear notebook output cells ..."
	$(ENV_PREFIX)nbstripout notebooks/*

.PHONY: switch-to-poetry
switch-to-poetry: ## Switch to poetry package manager.
	@echo "Switching to poetry ..."
	@if ! poetry --version > /dev/null; then echo 'poetry is required, install from https://python-poetry.org/'; exit 1; fi
	@rm -rf .venv
	@poetry init --no-interaction --name=a_flask_test --author=rochacbruno
	@echo "" >> pyproject.toml
	@echo "[tool.poetry.scripts]" >> pyproject.toml
	@echo "nx_neptune = 'nx_neptune.__main__:main'" >> pyproject.toml
	@cat requirements/default.txt | while read in; do poetry add --no-interaction "$${in}"; done
	@cat requirements/test.txt | while read in; do poetry add --no-interaction "$${in}" --dev; done
	@poetry install --no-interaction
	@mkdir -p .github/backup
	@mv requirements* .github/backup
	@mv setup.py .github/backup
	@echo "You have switched to https://python-poetry.org/ package manager."
	@echo "Please run 'poetry shell' or 'poetry run nx_neptune'"

.PHONY: init
init:             ## Initialize the project based on an application template.
	@./.github/init.sh
