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

Queues: with ``--queues FILE`` the runner reads named queues from a TOML file. The
notebooks in one queue run one after another, and the queues run at the same time. Put
notebooks that use the same graph in the same queue. A failure stops its own queue only.
Notebook paths are relative to the current directory. Example: notebook_test/queues.toml.

Exit codes: 0 passed, 1 failed, 2 not run, 130 interrupted. With queues, 0 means every
notebook passed.
"""

import argparse
import logging
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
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


def load_queues(path):
    """Return ``{queue name: [notebook Path]}`` from a TOML file. Raises ``ValueError`` on a bad file."""
    try:
        data = tomllib.loads(Path(path).read_text())
    except FileNotFoundError:
        raise ValueError(f"Queue file not found: {path}") from None
    except tomllib.TOMLDecodeError as exc:
        raise ValueError(f"Queue file {path} is not valid TOML: {exc}") from None
    tables = data.get("queues")
    if not isinstance(tables, dict) or not tables:
        raise ValueError(f"{path} has no [queues.<name>] tables")
    queues, seen = {}, {}
    for name, table in tables.items():
        notebooks = table.get("notebooks") if isinstance(table, dict) else None
        if (
            not notebooks
            or not isinstance(notebooks, list)
            or not all(isinstance(n, str) for n in notebooks)
        ):
            raise ValueError(
                f"Queue {name!r} needs a non-empty list: notebooks = [...]"
            )
        for nb in notebooks:
            if not Path(nb).is_file():
                raise ValueError(f"Queue {name!r}: notebook not found: {nb}")
            if nb in seen:
                raise ValueError(
                    f"{nb} is in both queue {seen[nb]!r} and queue {name!r}"
                )
            seen[nb] = name
        queues[name] = [Path(nb) for nb in notebooks]
    return queues


def _run_queue(name, notebooks, child_args, results, procs, lock, stop, done):
    """Run one queue's notebooks in order, each in its own runner process, prefixing output."""
    try:
        _run_queue_notebooks(name, notebooks, child_args, results, procs, lock, stop)
    finally:
        with lock:
            done.add(name)


def _run_queue_notebooks(name, notebooks, child_args, results, procs, lock, stop):
    for nb in notebooks:
        with lock:
            if stop.is_set():
                return
            proc = subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), str(nb), *child_args],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
                # Own session, so Ctrl-C reaches only this runner, which then sends each
                # child exactly one SIGINT (a second one could cut its cleanup short).
                start_new_session=True,
            )
            procs.append(proc)
        for line in proc.stdout:
            with lock:
                print(f"[{name}] {line}", end="", flush=True)
        code = proc.wait()
        results[(name, nb)] = {0: "passed", EXIT_INTERRUPTED: "interrupted"}.get(
            code, "failed"
        )
        if code != 0:
            return


def run_queues(queues, cell_timeout, keep):
    """Run every queue at the same time. Returns an exit code."""
    child_args = ["--cell-timeout", str(cell_timeout)] + (["--keep"] if keep else [])
    results = {(name, nb): "not run" for name, nbs in queues.items() for nb in nbs}
    procs, lock, stop, done = [], threading.Lock(), threading.Event(), set()
    threads = [
        threading.Thread(
            target=_run_queue,
            args=(name, nbs, child_args, results, procs, lock, stop, done),
            name=name,
            daemon=True,
        )
        for name, nbs in queues.items()
    ]
    for thread in threads:
        thread.start()
    interrupted = False
    try:
        for thread in threads:
            while thread.is_alive():
                thread.join(0.5)
    except KeyboardInterrupt:
        interrupted = True
        with lock:
            stop.set()
            # SIGINT, not SIGTERM: the child turns it into KeyboardInterrupt, exits 130
            # (reported as "interrupted") and removes its temp folder. SIGTERM skips both.
            for proc in procs:
                if proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
        # Wait on `done`, not Thread.join: a Ctrl-C that lands inside join() can leave a
        # thread looking finished while it is still recording its result.
        deadline = time.monotonic() + 30
        while len(done) < len(threads) and time.monotonic() < deadline:
            time.sleep(0.2)
        # Fallback for a child that did not stop in time.
        with lock:
            for proc in procs:
                if proc.poll() is None:
                    proc.terminate()

    print("\nSummary:")
    for (name, nb), status in results.items():
        print(f"  [{name}] {nb}  {status}")
    if interrupted:
        return EXIT_INTERRUPTED
    return 0 if all(status == "passed" for status in results.values()) else EXIT_FAILED


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "notebook", type=Path, nargs="?", help="path to the .ipynb file"
    )
    parser.add_argument(
        "--queues", type=Path, help="TOML file of queues to run instead of one notebook"
    )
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

    if (args.notebook is None) == (args.queues is None):
        parser.print_usage(sys.stderr)
        print("Give either one notebook or --queues FILE.", file=sys.stderr)
        return EXIT_NOT_RUN
    try:
        load_settings(os.environ.get("NB_ENV_FILE"))
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        return EXIT_NOT_RUN
    if args.queues is not None:
        try:
            queues = load_queues(args.queues)
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return EXIT_NOT_RUN
        return run_queues(queues, args.cell_timeout, args.keep)
    if not args.notebook.is_file():
        print(f"Notebook not found: {args.notebook}", file=sys.stderr)
        return EXIT_NOT_RUN

    return run_notebook(args.notebook, args.cell_timeout, args.keep)


if __name__ == "__main__":
    sys.exit(main())
