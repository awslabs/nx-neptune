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
	$(ENV_PREFIX)isort nx_neptune/ nx_plugin/ notebook_test/
	$(ENV_PREFIX)black nx_neptune/ nx_plugin/ tests/ notebook_test/

.PHONY: lint
lint:             ## Run flake8, black, mypy linters.
    ## import imports: plugin imports are available for external use
	$(ENV_PREFIX)flake8 nx_neptune/ nx_plugin/ notebook_test/
	$(ENV_PREFIX)black --check nx_neptune/ nx_plugin/ notebook_test/
	$(ENV_PREFIX)black --check tests/
	$(ENV_PREFIX)mypy --ignore-missing-imports nx_neptune/ nx_plugin/ notebook_test/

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

# Same tests as integ-test, run in parallel with pytest-xdist. INTEG_WORKERS sets the worker count.
# Tests that use the shared NETWORKX_GRAPH_ID graph stay together on one worker (see
# integ_test/conftest.py). Every extra worker can create more graphs at once, so check the
# account's graph quota before raising it.
INTEG_WORKERS ?= 3

.PHONY: integ-test-parallel
integ-test-parallel: ## Run all integration tests in parallel (requires NETWORKX_GRAPH_ID). Set INTEG_WORKERS (default 3).
	NETWORKX_PUBLIC_CONNECTIVITY=true NETWORKX_DELETION_PROTECTION=false \
	$(ENV_PREFIX)pytest -v -l --tb=short -n $(INTEG_WORKERS) --dist loadgroup integ_test/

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

# Run notebooks top to bottom in a real kernel, against real AWS. By default this runs the
# queues in QUEUES: notebooks in one queue run one after another, and the queues run at the
# same time. Set NB to run one notebook instead. Set NETWORKX_GRAPH_ID yourself if a notebook
# needs an existing graph. Pass extra options with ARGS, e.g.
#   make nb-test NB=notebooks/bfs_demo.ipynb ARGS=--keep
# Settings come from your shell, or from a KEY=value file named by NB_ENV_FILE (keep it outside the repo).
#
# Graphs the notebooks create get a public endpoint by default, because the runner usually
# runs on a laptop outside the graph's VPC and cannot reach a private one. Access still
# needs SigV4/IAM. Run inside the VPC with NETWORKX_PUBLIC_CONNECTIVITY=false make nb-test.
# Deletion protection is off so the notebooks can delete the graphs they create.
QUEUES ?= notebook_test/queues.toml
NB ?=
NETWORKX_PUBLIC_CONNECTIVITY ?= true
NETWORKX_DELETION_PROTECTION ?= false

.PHONY: nb-test
nb-test:          ## Run the notebook queues (QUEUES=...), or one notebook (NB=...), against real AWS.
	NETWORKX_PUBLIC_CONNECTIVITY=$(NETWORKX_PUBLIC_CONNECTIVITY) \
	NETWORKX_DELETION_PROTECTION=$(NETWORKX_DELETION_PROTECTION) \
	$(ENV_PREFIX)python notebook_test/run_notebook.py $(if $(NB),$(NB),--queues $(QUEUES)) $(ARGS)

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
    # pinned.
    #
    # `--disable-pip` is what actually keeps it off the network. `--no-deps`
    # alone still builds a temporary virtualenv and runs pip against the
    # requirements file: measured at 5.3s against 0.4s with the flag, on an
    # unchanged lock file. Valid here only because pip-compile has pinned every
    # line; it would be wrong on a loose requirements file.
	@echo "dependency audit ..."
	$(ENV_PREFIX)pip install "pip-audit>=2.7,<3"
	$(ENV_PREFIX)pip-audit --no-deps --disable-pip --progress-spinner off -r requirements.txt
	$(ENV_PREFIX)pip-audit --no-deps --disable-pip --progress-spinner off -r requirements-dev.txt

.PHONY: secret-scan
secret-scan:      ## Scan tracked files and history for secrets (needs gitleaks).
    # Install with `brew install gitleaks`, or from the releases page. CI pins a
    # version and verifies its checksum; a developer's own install is fine for
    # the same scan.
    #
    # THE PATH ALLOWLIST IN .gitleaks.toml is what keeps the filesystem pass off
    # .venv/, build output and local .env files: `gitleaks dir` does not read
    # .gitignore, so without it this target fails on a developer's machine for
    # files that were never committed and that CI never sees.
    #
    # Not `git ls-files | xargs gitleaks dir`, which looks equivalent and is a
    # trap: `gitleaks dir` with no path argument scans the current directory,
    # so an empty xargs batch silently scans everything the allowlist exists to
    # skip. Verified.
    #
    # The history pass is the one that catches a secret added and then deleted:
    # the working tree is clean afterwards, so the filesystem pass alone says
    # nothing is wrong while the key is still in the history of a public repo.
    #
    # `--redact` so a finding is never printed in full: these logs end up in
    # pull requests and terminals, and repeating a secret is a second
    # disclosure. Drop it when you need to see the value in order to fix it.
	@command -v gitleaks >/dev/null 2>&1 || { \
		echo "gitleaks not found. Install it with 'brew install gitleaks' or from"; \
		echo "https://github.com/gitleaks/gitleaks/releases, then re-run."; \
		exit 1; \
	}
	@echo "secret scan (working tree) ..."
	gitleaks dir . --no-banner --redact
	@echo "secret scan (history) ..."
	gitleaks git . --no-banner --redact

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
