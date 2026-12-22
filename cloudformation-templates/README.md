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
| ImportRoleArn | Role Neptune Analytics assumes for S3 import and export. Its trust carries no `aws:SourceAccount` or `aws:SourceArn` condition (see #763) |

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

### Neptune Analytics import role

Neptune Analytics assumes an IAM role to read S3 for imports and write it for exports. This
template ships a dedicated role for that, `ImportRole`: it is the `ImportRoleArn` output, and
the notebook receives it as `NETWORKX_S3_IAM_ROLE_ARN`.

Its `neptune-graph.amazonaws.com` trust carries no `aws:SourceAccount` or `aws:SourceArn`
condition. In testing, an import succeeded only with an unconditioned trust, and every
conditioned form failed with an error naming S3 rather than the trust policy. The measurement,
and what it does and does not establish, is in #763.

What stands in for the missing source condition is keeping the role narrow: `s3:GetObject`,
`s3:ListBucket`, `s3:PutObject` and `s3:DeleteObject` on this stack's staging bucket, plus
`kms:Decrypt`/`GenerateDataKey`/`DescribeKey` on that bucket's key. No Neptune actions, no Glue,
no logs, no SageMaker. `tests/cloudformation/test_import_role_policy.py` pins that set against
what the library's preflights check. (`s3:DeleteObject` is there because the export preflight
simulates it.)

Note what that bucket holds. `StagingBucket` is also where this stack puts Athena query results
(`athena-results/`) and datasets, and the output describes it as general use, so a role trusted
by the service without a source condition can read and write all of it — not just import and
export data. If that is too wide for your account, point the import and export at a separate
bucket and narrow `ImportRole` to it.

`ImportRole` takes effect only where the library reads `NETWORKX_S3_IAM_ROLE_ARN`:
`SessionManager` and `create_na_instance_with_s3_import` still pass the caller role; #685 makes
them use `s3_iam_role`. The proxy UI runs as its own role and is out of scope here.

`NotebookRole` is deliberately not changed. It keeps its conditioned `neptune-graph` statement,
so it still cannot be used for import — but it also holds Neptune administration, Glue table
writes and broader S3 access, and an unconditioned service trust on a role that powerful is a
much larger grant than the same trust on `ImportRole`.

The staging key's policy names `NotebookRole` but not `ImportRole` (naming it would create a
CloudFormation dependency cycle). `ImportRole` gets key access through the `AllowRootAccount`
delegation to IAM.

To check a deployed stack's role end to end, `make deployment-test` runs an import and an export
through it; see the module docstring in `deployment_test/` first, because the import resets the
graph you point it at.

See also the import-role requirements in the Getting Started prerequisites, which document the
same unconditioned-trust requirement for roles you build yourself.
