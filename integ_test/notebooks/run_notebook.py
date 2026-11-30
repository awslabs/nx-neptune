# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Run one Jupyter notebook top to bottom in a real kernel, against real AWS.

A real kernel gives the notebook the same event loop it has in Jupyter, so top-level
``await`` and ``async with`` behave as they do for a user. The notebook passes when no
cell raises. A cell that catches its own errors does not fail the run.

WARNING: notebooks create and delete real, billable Neptune Analytics graphs.

Before it starts, the runner shows how many graphs the account has in the region and asks
to continue. When the run ends it lists graphs that appeared during the run and are still
there. It never deletes anything.

Settings: optional ``KEY=value`` lines in the file named by ``NB_ENV_FILE`` (no searching).
A non-empty value already in the shell wins, and empty values are ignored. AWS credentials
and the region come from the shell.

Exit codes: 0 passed, 1 failed or left graphs behind, 2 not run.
"""

import argparse
import os
import shutil
import sys
import tempfile
from pathlib import Path

import boto3
import papermill as pm
from botocore.exceptions import BotoCoreError, ClientError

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


def list_graphs(client):
    """Return ``{graph_id: (name, status)}`` for every graph in the client's region."""
    graphs = {}
    for page in client.get_paginator("list_graphs").paginate():
        for graph in page["graphs"]:
            graphs[graph["id"]] = (graph["name"], graph["status"])
    return graphs


def confirm(count, region, assume_yes):
    """Show the graph count and ask to continue. Without a terminal, ``assume_yes`` is required."""
    print(f"Neptune Analytics graphs in {region}: {count}")
    print("This run creates and deletes real, billable graphs.")
    if assume_yes:
        return True
    if not sys.stdin.isatty():
        print("No terminal to ask on. Pass --yes to run without asking.")
        return False
    return input("Continue? [y/N] ").strip().lower() in ("y", "yes")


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
            stdout_file=sys.stdout,
            stderr_file=sys.stderr,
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
    parser.add_argument("--yes", action="store_true", help="do not ask before starting")
    parser.add_argument("--keep", action="store_true", help="keep the executed copy")
    args = parser.parse_args(argv)

    if not args.notebook.is_file():
        print(f"Notebook not found: {args.notebook}", file=sys.stderr)
        return EXIT_NOT_RUN
    try:
        load_settings(os.environ.get("NB_ENV_FILE"))
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        return EXIT_NOT_RUN

    try:
        client = boto3.client("neptune-graph")
        before = list_graphs(client)
    except (BotoCoreError, ClientError) as exc:
        print(
            "Could not list graphs, so nothing was started "
            f"({type(exc).__name__}). Check AWS credentials and region.",
            file=sys.stderr,
        )
        return EXIT_NOT_RUN
    if not confirm(len(before), client.meta.region_name, args.yes):
        print("Not started.")
        return EXIT_NOT_RUN

    code = run_notebook(args.notebook, args.cell_timeout, args.keep)

    try:
        after = list_graphs(client)
    except (BotoCoreError, ClientError) as exc:
        print(
            f"Could not check for leftover graphs ({type(exc).__name__}).",
            file=sys.stderr,
        )
        return code or EXIT_FAILED
    left = {
        gid: info
        for gid, info in after.items()
        if gid not in before and info[1] != "DELETING"
    }
    if left:
        print(
            "\nGraphs created during the run and still present (delete them yourself):"
        )
        for gid, (name, status) in sorted(left.items(), key=lambda kv: kv[1][0]):
            print(f"  {name}  {gid}  {status}")
        print(
            "This can include graphs someone else created in the account during the run."
        )
        return code or EXIT_FAILED
    return code


if __name__ == "__main__":
    sys.exit(main())
