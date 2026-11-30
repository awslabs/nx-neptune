# Running nx_neptune Notebooks on AWS

This directory contains Jupyter notebooks demonstrating the integration between NetworkX and Neptune Analytics.

## Algorithm Demos

- [pagerank_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/pagerank_demo.ipynb): Demonstrates PageRank algorithm implementation and visualization
- [bfs_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/bfs_demo.ipynb): Shows Breadth-First Search traversal with different parameters
- [degree_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/degree_demo.ipynb): Demonstrates Degree Centrality algorithm implementation
- [closeness_centrality_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/closeness_centrality_demo.ipynb): Shows Closeness Centrality traversal with different parameters
- [louvain_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/louvain_demo.ipynb): Demonstrates Louvain algorithm implementation
- [label_propagation_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/label_propagation_demo.ipynb): Demonstrates Label Propagation algorithm implementation

## Graph Over Data Lake

- [import_s3_table_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/import_s3_table_demo.ipynb): Project S3 Tables data into a graph, run Louvain, export results back to Iceberg
- [import_s3_table_embedding_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/import_s3_table_embedding_demo.ipynb): Project S3 Tables data with embeddings into a graph
- [import_s3_vector_embedding_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/import_s3_vector_embedding_demo.ipynb): Project S3 Vector embeddings via Athena federated query
- [import_databricks_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/import_databricks_demo.ipynb): Project Databricks tables via Athena federated query
- [import_snowflake_table_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/import_snowflake_table_demo.ipynb): Project Snowflake tables via Athena federated query
- [import_open_search_embedding_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/import_open_search_embedding_demo.ipynb): Project OpenSearch embeddings via Athena federated query
- [s3_import_export_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/s3_import_export_demo.ipynb): Import from and export to S3

## Session and Lifecycle Management

- [session_manager_comprehensive_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/session_manager_comprehensive_demo.ipynb): SessionManager API — create, import, analyze, export, destroy
- [instance_mgmt_lifecycle_demo.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/instance_mgmt_lifecycle_demo.ipynb): Demonstrates the usage of explicit instance management
- [instance_mgmt_with_configuration.ipynb](https://github.com/awslabs/nx-neptune/blob/main/notebooks/instance_mgmt_with_configuration.ipynb): Demonstrates the usage of implicit instance management

## Running on AWS Neptune Notebooks

You can run these notebooks on AWS Neptune Notebook, which provides a flexible Jupyter notebook environment. Here's how to set up and run these notebooks:

### Prerequisites

1. An active Neptune Analytics instance in your AWS account
2. Appropriate IAM permissions (as described in the main [README](../README.md)):
   1. To run NetworkX algorithms or sync-data with Neptune Analytics 
      - `neptune-graph:ReadDataViaQuery`
      - `neptune-graph:WriteDataViaQuery`
      - `neptune-graph:DeleteDataViaQuery`
   2. To create/delete a new Neptune Analytics graph:
      - `neptune-graph:CreateGraph`
      - `neptune-graph:TagResource`
      - `neptune-graph:DeleteGraph` (for delete)
   3. To start/stop a Neptune Analytics graph:
      - `neptune-graph:StartGraph`
      - `neptune-graph:StopGraph`
   4. To save/restore a Neptune Analytics snapshot:
      - `neptune-graph:CreateGraphSnapshot` (for save)
      - `neptune-graph:RestoreGraphFromSnapshot` (for restore)
      - `neptune-graph:DeleteGraphSnapshot` (for delete)
      - `neptune-graph:TagResource`
   5. To import/export data with S3: 
      - `s3:GetObject` (for import)
      - `s3:PutObject` (for export)
      - `s3:ListBucket` (for export)
      - `s3:DeleteBucket` (for delete)
      - `kms:Decrypt`
      - `kms:GenerateDataKey`
      - `kms:DescribeKey`
   6. To read/write data with a datalake in S3 Tables:
      - _The S3 bucket permissions listed above, plus:_
      - `athena:StartQueryExecution`
      - `athena:GetQueryExecution`
4. Access to AWS Neptune Notebook

Note: you can check the permissions of your iam user by calling `instance_management.validate_permissions()`.

### Step 1: Create a Neptune Notebook Instance

AWS Neptune Notebook provides a streamlined way to create Jupyter notebooks that are pre-configured for Neptune Analytics. 
For the simplest setup experience, we recommend using the Neptune console to create your notebook instance.
Visit the [Neptune Workbench documentation](https://docs.aws.amazon.com/neptune/latest/userguide/graph-notebooks.html) for more information on Neptune-managed notebooks.

If you prefer to create a Neptune Notebook instance manually, follow these steps:

1. **Navigate to the AWS Neptune console**:
   - Sign in to your AWS Management Console
   - Search and select for "Neptune" in the services search bar

   ![Neptune Console Navigation](./img/neptune_main.png)
   *Figure 1: Navigating to the Neptune console in AWS Management Console*

2. **Access the Notebook Instances section**:
   - In the left navigation panel, click on "Notebooks"

   ![Neptune Notebook Section](./img/neptune_notebook_section.png)
   *Figure 2: Accessing the Notebook instances section in Neptune console*

3. **Create a new notebook instance**:
   - Click the orange "Create notebook" button on top right corner 
   - This will open the notebook instance creation form with several sections
   - The following steps will guide you through filling out each section of this form

   ![Create Notebook Button](./img/create_notebook_button.png)
   *Figure 3: Create notebook button in the Neptune console*

4. **Configure the notebook instance**:

   - **Neptune Service Configuration**:
     - Select **Analytics** service 
   
     ![Neptune Service Configuration](./img/neptune_service_config.png)
     *Figure 4: Neptune service configuration section*
   
   - **Graph Selection**:
     - Select the specific Neptune Analytics graph you want to work with
     - This graph ID will be automatically configured in your notebook environment
   
     ![Graph Selection](./img/graph_selection.png)
     *Figure 5: Neptune Analytics graph selection*
   
   - **Notebook Instance Type**:
     - Choose an appropriate size based on your workload
       - For testing and development: `ml.t3.medium` is cost-effective
       - For larger graphs or complex algorithms: Consider `ml.t3.xlarge` or larger
   
     ![Notebook Instance Settings](./img/notebook_instance_settings.png)
     *Figure 6: Configuring notebook instance settings*
   
   - **IAM Role Configuration**:
     - Select "Create a new role" if you don't have one already configured
     - Ensure the role has these permissions:
       - `neptune-graph:ReadDataViaQuery`
       - `neptune-graph:WriteDataViaQuery`
       - `neptune-graph:DeleteDataViaQuery`
       - `neptune-graph:CreateGraph`
       - `neptune-graph:TagResource`
       - `neptune-graph:DeleteGraph`
     - For additional operations, call `instance_management.validate_permissions()` to validate the iam user has the appropriate permissions.  
   
     ![IAM Role Configuration](./img/iam_role_config.png)
     *Figure 7: IAM role configuration for Neptune notebook*
   
   - **Network Configuration**:
     - VPC: Select the same VPC as your Neptune Analytics instance. 
     - Subnet: Choose a subnet with internet access (for package downloads)
     - Security group: Select or create a security group that allows:
       - Outbound traffic to Neptune Analytics endpoints
       - Inbound traffic on port 443 (HTTPS) for accessing the notebook
     - Direct Connect: Enable if you're connecting from an on-premises network

     ![Network Configuration](./img/network_config.png)
     *Figure 8: Network configuration settings*

5. **Create the instance**:
   - Review your configuration
   - Click "Create notebook" at the bottom of the page

   ![Create Button](./img/create_button.png)
   *Figure 10: Final creation button for the notebook instance*

6. **Wait for provisioning**:
   - The instance status will show as "Pending" while it's being created
   - This typically takes 2-5 minutes
   - When the status changes to "Ready", your notebook is ready to use

   ![Notebook Status](./img/notebook_status.png)
   *Figure 11: Notebook instance status during provisioning*

7. **Access the notebook**:
   - Once the status is "Ready", click "Open JupyterLab"
   - This will open the JupyterLab interface in a new browser tab

   ![Open JupyterLab](./img/open_jupyterlab.png)
   *Figure 12: Opening the JupyterLab interface*

### Step 2: Prepare the Environment

The nx_neptune package requires Python 3.11 or higher. 
While the default Python version in Neptune notebooks may be lower, 
we'll install Python 3.12 to ensure compatibility and access to the latest features. 
Note that Python 3.11 is the minimum requirement, but Python 3.12 is recommended for optimal performance.

Once your Neptune notebook instance is running:

1. **Upload the package and notebooks**:
   - First, build the wheel file locally:
     ```bash
     cd ./nx-neptune
     # On your local machine run:
     python -m pip wheel -w dist .
     # creates dist/nx_neptune-0.10.0-py3-none-any.whl
     ```
   - In JupyterLab, use the upload button (↑) in the file browser to upload:
     - The `.whl` file from your local `dist/` directory
     - The notebook files (`pagerank_demo.ipynb` and `bfs_demo.ipynb`)
     
     ![Upload button](./img/artifacts_upload.png)
     *Figure 12: Opening the JupyterLab interface*

2. **Upgrade Python version to 3.12 / Install required package **:
   - Open a terminal in JupyterLab (File > New > Terminal)
   - Run the following commands:
     ```bash
     # Check current Python version
     conda create -n python_312 python=3.12.*
     
     # Activate the venv
     source activate python_312 
     
     # Install required packages
     python -m pip install ipykernel jupyterlab matplotlib scipy
     
     # Install the uploaded wheel file
     pip install /home/ec2-user/SageMaker/nx_neptune-0.10.0-py3-none-any.whl
     
     # Verify the installation
     pip list | grep nx-neptune
     
     # Install as bootstrap option
     python -m ipykernel install --user --name python_312 --display-name networkx_312_env
     ```

### Step 3: Run the Examples

1. **Open the uploaded notebooks** in JupyterLab
    ![Upload button](./img/artifacts_upload.png)
    *Figure 12: Opening the JupyterLab interface*

2. **Select the kernel**:
   - Click on the kernel selector in the top right of the notebook
   - Choose "conda_python_312" kernel
    ![select python](./img/python_select.png)
    *Figure 13: Select Python 3.12 kernel*

3. **Set Your Graph ID**:
   - In a notebook cell, set your Neptune Analytics Graph ID:
     ```python
     %env NETWORKX_GRAPH_ID=<your-neptune-analytics-graph-id>
     ```
   - Or you can set it directly in your code:
     ```python
     import os
     os.environ['NETWORKX_GRAPH_ID'] = '<your-neptune-analytics-graph-id>'
     ```

4. **Run the notebook**:
   - Execute the cells sequentially to see the demonstrations

For more information, refer to the [AWS SageMaker Documentation](https://docs.aws.amazon.com/sagemaker/latest/dg/nbi.html) and [AWS Neptune Documentation](https://docs.aws.amazon.com/neptune/latest/userguide/graph-notebooks.html).
