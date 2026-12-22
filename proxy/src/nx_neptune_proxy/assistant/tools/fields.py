# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

"""Field-fill tools (supervisor job 2): choose and apply single Import form fields,
without rebuilding the mapping."""

from nx_neptune_proxy.assistant.aws.athena import list_buckets as _list_buckets
from nx_neptune_proxy.assistant.aws.athena import validate_bucket as _validate_bucket
from nx_neptune_proxy.assistant.tools.context import TurnContext


def make_field_tools(ctx: TurnContext) -> list:
    """Tools for picking a staging bucket and setting individual form fields."""

    def list_buckets() -> str:
        """List the S3 buckets available for an import's export/staging.

        Use this when the user asks which buckets/output locations exist, or
        needs to pick a bucket for an import — so you can name real options
        (the same list the import page's bucket selector shows) instead of
        asking them to type one. Read-only, region-filtered."""
        buckets = _list_buckets()
        if not buckets:
            return "No S3 buckets are available in the configured region."
        return f"Available S3 buckets: {', '.join(buckets)}."

    def validate_bucket(bucket: str) -> str:
        """Validate ONE picked S3 bucket, like pressing Validate on it.

        Run this only after the user has picked a specific bucket (step 4 of
        the field-fill flow) — not on your recommendations. It checks that
        the bucket exists/is accessible and (when a region is configured) is
        in the expected region, reusing the same checks as the UI's Validate
        button. Report the result; only set the bucket field after it passes
        and the user confirms."""
        checks = _validate_bucket(bucket)
        failed = [c for c in checks if not c["passed"]]
        if not failed:
            return f"Bucket '{bucket}' is valid: " + "; ".join(
                c["message"] for c in checks
            )
        return f"Bucket '{bucket}' failed validation: " + "; ".join(
            f'{c["check"]}: {c["message"]}' for c in failed
        )

    def update_import_fields(
        bucket: str = "",
        graph_name: str = "",
        database: str = "",
    ) -> str:
        """Set individual Import form fields WITHOUT rebuilding the mapping.

        This is how you actually APPLY a single-field choice to the form —
        e.g. step 5 of the bucket flow: after the user picks and confirms a
        staging bucket, call update_import_fields(bucket=...) to set it. Pass
        ONLY the fields the user confirmed; the rest are left untouched so
        any node/edge/graph queries already on the form are preserved. Do not
        claim a field is set unless you called this tool."""
        updates = {
            k: v
            for k, v in (
                ("bucket", bucket),
                ("graph_name", graph_name),
                ("database", database),
            )
            if v
        }
        if not updates:
            return "No fields to update; specify a bucket, graph_name, or database."
        # Merge onto any proposal already built this turn so setting one
        # field never clobbers previously proposed queries.
        ctx.merge_proposal(**updates)
        return f"Set import field(s): {', '.join(sorted(updates))}."

    return [list_buckets, validate_bucket, update_import_fields]
