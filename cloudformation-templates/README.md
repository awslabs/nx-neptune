# nx-neptune CloudFormation Template

This template creates a Neptune Analytics graph and a SageMaker notebook instance with `nx_neptune` pre-installed, environment variables pre-configured, and S3 import/export support.

> **Caution: for demonstration only. Deploy into an isolated AWS account.**
> This template is a demo environment, not a production deployment. Deploy it only into a dedicated, isolated AWS account (for example a sandbox account) that holds no other Neptune Analytics graphs, snapshots or data you need to protect.
>
> The notebook's IAM role is scoped to the account and region, not to the stack. Code running in the notebook can therefore read, export, snapshot, reset and delete other Neptune Analytics graphs and snapshots in the same account and region.

## What it creates

- **Neptune Analytics graph** with configurable provisioned memory
- **SageMaker notebook instance** with `nx_neptune` installed and environment variables set
- **S3 staging bucket** with versioning + KMS encryption for import/export, datasets, Athena results, and general use
- **KMS key** for S3 bucket encryption
- **IAM role and policy** with Neptune, S3, KMS, Athena, Glue, and SageMaker permissions

### Notebook environment variables

The following are automatically set on the notebook instance for all Jupyter kernels:

| Variable | Value |
|----------|-------|
| `NETWORKX_GRAPH_ID` | The created graph's ID |
| `AWS_REGION` | Stack region |
| `NETWORKX_S3_EXPORT_BUCKET_PATH` | `s3://<bucket>/export/` |
| `NETWORKX_S3_IMPORT_BUCKET_PATH` | `s3://<bucket>/import/` |
| `NETWORKX_STAGING_BUCKET` | `s3://<bucket>/staging` |

## Prerequisites

- AWS CLI configured with valid credentials
- IAM permissions to create CloudFormation stacks, Neptune Analytics graphs, SageMaker notebooks, S3 buckets, KMS keys, and IAM roles

## Deploy with script

The provided script handles building, uploading assets, and deploying the stack:

```bash
./cloudformation-templates/deploy.sh                                # defaults: nx-neptune-demo, us-west-1, no wheel build
./cloudformation-templates/deploy.sh nx-neptune-demo us-east-1      # custom stack name and region
./cloudformation-templates/deploy.sh nx-neptune-demo us-east-1 true # build and deploy a local wheel
```

The script accepts three positional arguments:

| Argument | Position | Default | Description |
|----------|----------|---------|-------------|
| `STACK_NAME` | 1st | `nx-neptune-demo` | CloudFormation stack name (also used as `ApplicationId`, max 16 characters) |
| `REGION` | 2nd | `us-west-1` | AWS region |
| `BUILD_WHEEL` | 3rd | `false` | Set to `true` to build and deploy a local wheel; `false` installs from PyPI |

Notes: 
 - The stack name is passed as the `ApplicationId` parameter, which names all created resources. 

## Deploy with `aws cloudformation` CLI

Build the wheel and zip the notebooks:

```bash
python -m pip wheel -w dist .
zip -r /tmp/notebooks.zip notebooks/
```

Upload both to an S3 bucket:

```bash
aws s3 cp dist/nx_neptune-*.whl s3://your-bucket/nx-neptune/
aws s3 cp /tmp/notebooks.zip s3://your-bucket/nx-neptune/
```

Deploy with the S3 prefix:

```bash
aws cloudformation deploy \
  --stack-name nx-neptune-demo \
  --template-file cloudformation-templates/nx-neptune-sagemaker.json \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides AssetsS3Prefix=s3://your-bucket/nx-neptune
```

If no `.whl` is found in the prefix, `nx_neptune` is installed from PyPI.

### Parameters

These are the `--parameter-overrides` accepted by the CloudFormation template:

| Parameter | Description | Default |
|-----------|-------------|---------|
| ApplicationId | Application id used to name all resources (max 16 characters) | `nx-neptune` |
| ProvisionedMemory | Number of m-NCUs for the graph (16, 32, 64) | `16` |
| GlueDatabaseScope | **Required.** Glue database the notebook may create/update/drop Iceberg export tables in. Scopes `glue:CreateTable`/`glue:UpdateTable`/`glue:DeleteTable` and sets `NETWORKX_S3_TABLES_DATABASE`. | _(required)_ |
| PublicConnectivity | Enable public connectivity for the graph. `false` = private (VPC-only); the bundled notebook is **not** placed in the graph's VPC, so set `true` to run the demo today. | `false` |
| DeletionProtection | Protect the graph from deletion (`false` for ephemeral/demo graphs) | `true` |
| NotebookInstanceType | SageMaker instance type | `ml.t3.medium` |
| AssetsS3Prefix | S3 prefix containing `notebooks.zip` and optionally a `.whl`. Must be in the same account as the stack. | _(required)_ |

> **Note on `PublicConnectivity`.** The `false` default is the secure posture, but
> this template doesn't place the notebook in the graph's VPC — so with `false` the
> notebook can't reach the graph. Set `PublicConnectivity=true` to run the demo today
> (a deliberate opt-in). A VPC-placed variant is planned, after which `false` becomes
> the working secure default.

### Example with all parameters

```bash
aws cloudformation deploy \
  --stack-name nx-neptune-demo \
  --template-file cloudformation-templates/nx-neptune-sagemaker.json \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    ApplicationId=my-custom-name \
    ProvisionedMemory=32 \
    PublicConnectivity=true \
    NotebookInstanceType=ml.t3.large \
    AssetsS3Prefix=s3://your-bucket/nx-neptune
```

> The example sets `PublicConnectivity=true` because the bundled notebook is not
> placed in the graph's VPC yet (see the note above). Use `false` only once the
> client can reach the graph privately.

## Outputs

| Output | Description |
|--------|-------------|
| GraphId | Neptune Analytics graph ID |
| NotebookURL | SageMaker notebook URL |
| StagingBucketName | S3 bucket for import/export, datasets, Athena results, and general use |
| ImportRoleArn | Role Neptune Analytics assumes for S3 import and export. Its trust is unconditioned because the service does not satisfy `aws:SourceAccount` or `aws:SourceArn` |

```bash
aws cloudformation describe-stacks --stack-name nx-neptune-demo --query 'Stacks[0].Outputs'
```

## Stack Teardown

The staging bucket has versioning enabled, so you must delete all object versions before stack deletion.

Use the provided script which handles bucket cleanup and stack deletion:

```bash
./cloudformation-templates/teardown.sh                      # defaults: nx-neptune-demo, us-west-1
./cloudformation-templates/teardown.sh nx-neptune-demo us-east-1
```

> **Upgrading from an earlier deploy.** The assets bucket name is now scoped per
> stack (`nx-neptune-assets-<stack>-<account>-<region>`). If you deployed before
> this change, the old `nx-neptune-assets-<account>-<region>` bucket is no longer
> matched by `teardown.sh`; delete it by hand with
> `aws s3 rb s3://nx-neptune-assets-<account>-<region> --force`.

Or manually:

```bash
# Empty the bucket (including versioned objects)
aws s3 rm s3://<your-bucket> --recursive

# Delete the stack
aws cloudformation delete-stack --stack-name nx-neptune-demo
aws cloudformation wait stack-delete-complete --stack-name nx-neptune-demo
```

## Notes

- The Neptune Analytics graph takes ~5–10 minutes to create
- Environment variables are set via `jupyter_notebook_config.py` and require a notebook stop/start to update
- On every notebook stop/start, `OnStart` re-installs `nx_neptune` (from the `.whl` if provided, otherwise PyPI)

### Neptune Analytics import role trust policy

Neptune Analytics assumes an IAM role to read S3 for imports and write it for exports. This
template provides a dedicated role for that, `ImportRole`, exported as the `ImportRoleArn`
output and set in the notebook as `NETWORKX_S3_IAM_ROLE_ARN`. It exists because of the
measurement below.

**`ImportRole` covers the NetworkX backend only.** It takes effect where the library reads
`NETWORKX_S3_IAM_ROLE_ARN` — that is, `nx.config.backends.neptune.s3_iam_role` via
`na_graph.get_config()`. These paths resolve their role from the STS caller identity instead,
so on this stack they pass `NotebookRole`, whose `neptune-graph` trust keeps the conditioned
statement and is rejected for exactly the reason measured below:

| Entry point | Status |
| --- | --- |
| `SessionManager` (import, export, preflight) | fixed by #685 |
| `create_na_instance_with_s3_import` — used by `notebooks/session_manager_comprehensive_demo.ipynb` | fixed by #685 |
| The proxy UI | runs as its own role; out of scope here |

Until #685 lands, imports driven through those first two paths on this stack are not expected
to work. Nothing in this PR changes them.

#### What was measured

On 2026-11-11, in `us-east-1`, against a 16 m-NCU graph, via `StartImportTask`, one throwaway
role per form, one run each:

| Trust condition on the `neptune-graph.amazonaws.com` principal | Result |
| --- | --- |
| `StringEquals aws:SourceAccount` | rejected |
| `ArnLike aws:SourceArn …:neptune-graph:<region>:<acct>:graph/*` | rejected |
| `ArnLike aws:SourceArn …:neptune-graph:<region>:<acct>:*` | rejected |
| both of the above together | rejected |
| no condition | accepted, import succeeded |

Every rejection returned the same message, which names S3 and not trust:

```
ValidationException: The S3 arn s3://<bucket>/<prefix>/ is inaccessible or your role
does not have access to it.
```

The accepted run used the same bucket, the same S3 read policy and the same IAM propagation
delay as the rejected ones, so the trust condition was the only variable that changed.

**What this does and does not establish.** It establishes that these four conditioned forms
were rejected and that an unconditioned one was accepted, under those conditions. It does not
establish *why*: the natural reading is that the service does not supply those context keys, but
this was one run per form, in one region, through one API, and the conditioned roles produced no
`AssumeRole` events in CloudTrail at all — which fits a rejection before any assume attempt just
as well as a condition that failed to match. Other operators and ARN shapes were not tried. If
you need certainty for your own threat model, re-run it (below) rather than relying on this.

#### Why `ImportRole` has no trust condition, and why that is contained

An `aws:SourceAccount` or `aws:SourceArn` condition is the usual confused-deputy protection for
a service principal, and `ImportRole` does not have one, because with one it cannot do its job.
The protection is replaced by making the role not worth confusing: its only permissions are
`s3:GetObject`, `s3:ListBucket`, `s3:PutObject` and `s3:DeleteObject` on this stack's staging
bucket, and `kms:Decrypt`/`GenerateDataKey`/`DescribeKey` on that bucket's key. No Neptune
actions, no Glue, no logs, no SageMaker. Anything that managed to have the service assume it
could read, write and delete objects in one bucket.

`s3:DeleteObject` is there because the export preflight
(`has_export_to_s3_permissions`) simulates it, and export is how the demo notebook gets data
into the bucket in the first place; `tests/cloudformation/test_import_role_policy.py` pins the
whole set against what the preflights check.

**What is not established: cross-account containment.** The reasoning above is about blast
radius, not about who can trigger it. The role's ARN is a stack output and its name is
predictable, and without a source condition the only thing stopping another account from naming
it in its own `StartImportTask`/`StartExportTask` is Neptune Analytics refusing a role it was
not passed legitimately. That refusal has **not been tested here**, and the bucket it guards
also holds Athena results and any datasets staged in it.

Narrowing the grants to a fixed set of prefixes is the obvious mitigation, and it does not work
today, for two independent reasons:

- The proxy stages each import under its own `<staging-bucket>/<projection-id>/` prefix, where
  the id is a UUID generated per projection. A grant limited to `import/`, `export/` and
  `athena-results/` would refuse those writes and break the proxy's import pipeline.
- An `s3:prefix` condition on `ListBucket` makes the permission preflight report the policy as
  insufficient, because the simulation sends no context keys for the condition to match.

So the options are a bucket dedicated to this stack — which is what `StagingBucket` is — or a
per-prefix scheme that the proxy and the preflight both understand. If cross-account exposure
matters for your threat model, run `StartImportTask` and `StartExportTask` with this role's ARN
from a second account and confirm they are refused before relying on the stack.

`NotebookRole` is deliberately **not** changed. It keeps its conditioned `neptune-graph`
statement, which means it still cannot be used for import — but it also holds Neptune
administration, Glue table writes and broader S3 access, and an unconditioned service trust on
a role that powerful is a much larger grant than the same trust on `ImportRole`.

The staging key's policy names `NotebookRole` but not `ImportRole` (naming it would create a
CloudFormation dependency cycle). `ImportRole` gets key access through the `AllowRootAccount`
delegation to IAM.

See also the import-role requirements in the Getting Started prerequisites, which document the
same unconditioned-trust requirement for roles you build yourself.

#### To re-measure

The measurement lives in `deployment_test/`, not `integ_test/`: the latter exercises the Python
library against AWS resources, while this checks the behaviour of what the template deploys. It
has its own make target, so a routine `make integ-test` cannot trigger it.

**It destroys the graph's data.** Before the one import whose outcome is asserted it calls
`reset_graph` with `skipSnapshot=True`, so there is no snapshot to restore from. It also
creates and deletes throwaway IAM roles prefixed `nxn-trusttest-` and starts real imports.
Point it at a disposable graph.

`make deployment-test` sets `NX_RUN_TRUST_MEASUREMENT=1` itself, so that variable is not the
opt-in. The reset is gated separately on `NX_TRUST_TEST_ALLOW_RESET`, which must equal
`NETWORKX_GRAPH_ID` — naming the graph you accept losing is the opt-in, and the module is
skipped without it:

```bash
NETWORKX_GRAPH_ID=g-xxxxx \
  NX_TRUST_TEST_ALLOW_RESET=g-xxxxx \
  NETWORKX_S3_EXPORT_BUCKET_PATH=s3://<bucket>/<prefix>/ \
  make deployment-test
```

The export case writes to a sibling prefix, `<prefix>-trust-export-<run-id>/`, so that its own
output is never fed back into a later import, and empties it afterwards on a best-effort basis.

It records a verdict per form, and asserts two of them: the shipped `no_condition` import must
succeed, and the export must succeed. The conditioned forms are record-only — read the per-form
summary it prints for those. The IAM propagation wait is
`NX_TRUST_TEST_IAM_WAIT_SECONDS` (default 20 seconds); raise it if a form is rejected
unexpectedly, since too short a wait looks the same as a refused trust.
