# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Run one Jupyter notebook top to bottom in a real kernel, against real AWS.

A real kernel gives the notebook the same event loop it has in Jupyter, so top-level
``await`` and ``async with`` behave as they do for a user. The notebook passes when no
cell raises. A cell that catches its own errors does not fail the run.

The runner creates no graphs. A notebook that needs an existing graph reads
NETWORKX_GRAPH_ID from the environment, like any other setting.

Settings: optional ``KEY=value`` lines in the file named by ``NB_ENV_FILE`` (no searching).
A non-empty value already in the shell wins, and empty values are ignored. AWS credentials
and the region come from the shell.

Exit codes: 0 passed, 1 failed, 2 not run, 130 interrupted.
"""

import argparse
import logging
import os
import shutil
import sys
import tempfile
from pathlib import Path

import papermill as pm

EXIT_FAILED = 1
EXIT_NOT_RUN = 2
EXIT_INTERRUPTED = 130


def load_settings(env_file):
    """Load ``KEY=value`` lines from ``env_file`` into the environment.

    Does nothing when ``env_file`` is empty. Raises ``FileNotFoundError`` when it names a
    file that does not exist. Returns the names (never the values) that were set.
    """
    if not env_file or not env_file.strip():
        return []
    path = Path(env_file.strip())
    if not path.is_file():
        raise FileNotFoundError(
            f"NB_ENV_FILE points to a file that does not exist: {path}"
        )
    applied = []
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not key:
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if not value or os.environ.get(key):
            continue
        os.environ[key] = value
        applied.append(key)
    return applied


def run_notebook(source, cell_timeout, keep):
    """Execute ``source`` in a real kernel from its own folder. Returns an exit code."""
    out_dir = Path(tempfile.mkdtemp(prefix="nb-test-"))
    output = out_dir / source.name
    try:
        pm.execute_notebook(
            str(source),
            str(output),
            cwd=str(source.parent),
            log_output=True,
            progress_bar=False,
            execution_timeout=cell_timeout,
        )
    except pm.PapermillExecutionError as exc:
        print(f"\nNotebook failed: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        return EXIT_INTERRUPTED
    finally:
        if keep:
            print(f"Executed copy kept at {output} (it holds the cell output)")
        else:
            shutil.rmtree(out_dir, ignore_errors=True)
    print(f"\nNotebook passed: {source.name}")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("notebook", type=Path, help="path to the .ipynb file")
    parser.add_argument(
        "--cell-timeout",
        type=int,
        default=int(os.environ.get("NB_CELL_TIMEOUT") or 3600),
        help="seconds allowed for one cell (default 3600, or NB_CELL_TIMEOUT)",
    )
    parser.add_argument("--keep", action="store_true", help="keep the executed copy")
    args = parser.parse_args(argv)

    # papermill reports each cell ("Executing Cell N" ... "Ending Cell N") and its output
    # through its own logger, which prints nothing until it has a handler.
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(message)s"))
    pm_log = logging.getLogger("papermill")
    pm_log.addHandler(handler)
    pm_log.setLevel(logging.INFO)
    pm_log.propagate = False

    if not args.notebook.is_file():
        print(f"Notebook not found: {args.notebook}", file=sys.stderr)
        return EXIT_NOT_RUN
    try:
        load_settings(os.environ.get("NB_ENV_FILE"))
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        return EXIT_NOT_RUN

    return run_notebook(args.notebook, args.cell_timeout, args.keep)


if __name__ == "__main__":
    sys.exit(main())
