# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Turn ``.pip-audit-ignore`` into ``--ignore-vuln`` arguments for pip-audit.

Without an escape hatch the dependency gate has one failure mode that nobody can
clear: an advisory lands against a pinned dependency with no fixed release, or
with a fix that needs a breaking bump, and every pull request goes red until
somebody edits the Makefile by hand. The hatch has to be auditable, so each
entry carries an owner, a reason and an expiry, and an expired entry fails the
build rather than quietly living forever.

Usage:
    python scripts/pip_audit_ignore.py [--file .pip-audit-ignore]

Prints the arguments on stdout, and exits non-zero if any entry has expired or
the file does not parse.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import re
import sys
from pathlib import Path
from typing import NamedTuple

DEFAULT_FILE = ".pip-audit-ignore"

# VULN-ID  expires=YYYY-MM-DD  owner=handle  free-text reason
_FIELD = re.compile(r"(?P<key>expires|owner)=(?P<value>\S+)")


class Entry(NamedTuple):
    vuln_id: str
    expires: _dt.date
    owner: str
    reason: str
    lineno: int


def parse(path: Path) -> list[Entry]:
    """Read the ignore file. Raises ValueError on a malformed entry."""
    entries: list[Entry] = []
    if not path.exists():
        return entries

    for lineno, raw in enumerate(path.read_text().splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue

        vuln_id, _, rest = line.partition(" ")
        fields = {m["key"]: m["value"] for m in _FIELD.finditer(rest)}

        missing = {"expires", "owner"} - fields.keys()
        if missing:
            raise ValueError(
                f"{path}:{lineno}: {vuln_id} is missing "
                f"{', '.join(sorted(missing))}. Every entry needs "
                f"expires=YYYY-MM-DD and owner=<handle>."
            )

        try:
            expires = _dt.date.fromisoformat(fields["expires"])
        except ValueError as exc:
            raise ValueError(
                f"{path}:{lineno}: {vuln_id} has an unreadable expires= "
                f"({fields['expires']!r}); use YYYY-MM-DD."
            ) from exc

        reason = _FIELD.sub("", rest).strip()
        if not reason:
            raise ValueError(
                f"{path}:{lineno}: {vuln_id} has no reason. Say why this is "
                f"being accepted, so the next person can judge it."
            )

        entries.append(Entry(vuln_id, expires, fields["owner"], reason, lineno))

    return entries


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", default=DEFAULT_FILE, type=Path)
    args = parser.parse_args(argv)

    try:
        entries = parse(args.file)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    today = _dt.date.today()
    expired = [e for e in entries if e.expires < today]
    if expired:
        print(
            f"{args.file}: {len(expired)} ignore entr"
            f"{'y has' if len(expired) == 1 else 'ies have'} expired. "
            f"Re-check the advisory, then either fix it or renew the entry "
            f"with a new expiry and a current reason.",
            file=sys.stderr,
        )
        for e in expired:
            print(
                f"  line {e.lineno}: {e.vuln_id} expired {e.expires} "
                f"(owner {e.owner})",
                file=sys.stderr,
            )
        return 1

    # Only stdout carries the arguments, so the Makefile can substitute it
    # directly; anything informational goes to stderr.
    for e in entries:
        print(
            f"  ignoring {e.vuln_id} until {e.expires} (owner {e.owner})",
            file=sys.stderr,
        )
    print(" ".join(f"--ignore-vuln {e.vuln_id}" for e in entries))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
