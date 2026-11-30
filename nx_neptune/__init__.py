# Copyright 2025 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
#     http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
# ANY KIND, either express or implied. See the License for the specific
# language governing permissions and limitations under the License.
from .algorithms import louvain_communities
from .algorithms.centrality.closeness import closeness_centrality
from .algorithms.centrality.degree_centrality import (
    degree_centrality,
    in_degree_centrality,
    out_degree_centrality,
)
from .algorithms.communities.label_propagation import (
    asyn_lpa_communities,
    fast_label_propagation_communities,
    label_propagation_communities,
)
from .algorithms.communities.wcc import weakly_connected_components
from .algorithms.link_analysis.pagerank import pagerank
from .algorithms.link_prediction.jaccard import jaccard_coefficient
from .algorithms.traversal.bfs import bfs_edges, bfs_layers, descendants_at_distance
from .clients import Edge, Node
from .instance_management import (
    create_csv_table_from_s3,
    create_graph_snapshot,
    create_iceberg_table_from_table,
    create_na_instance,
    create_na_instance_from_snapshot,
    create_na_instance_with_s3_import,
    delete_graph_snapshot,
    delete_na_instance,
    drop_athena_table,
    empty_s3_bucket,
    export_athena_table_to_s3,
    export_csv_to_s3,
    get_athena_query_results,
    import_csv_from_s3,
    start_na_instance,
    stop_na_instance,
    update_na_instance_size,
    validate_athena_query,
    validate_permissions,
)
from .interface import BackendInterface
from .na_graph import (
    NETWORKX_GRAPH_ID,
    NETWORKX_S3_IAM_ROLE_ARN,
    NeptuneGraph,
    set_config_graph_id,
)
from .property_graph import (
    AthenaTableMetadata,
    PropertyGraph,
    PropertyGraphError,
    PropertyGraphSchemaError,
    PropertyGraphSyntaxError,
    StaticTableMetadata,
    parse_property_graph,
    property_graph_to_sql,
)
from .session_manager import CleanupTask, SessionManager
from .utils.decorators import configure_if_nx_active

__version__ = "0.10.0"

__all__ = [
    # environment variables
    "NETWORKX_GRAPH_ID",
    "NETWORKX_S3_IAM_ROLE_ARN",
    # algorithms
    "bfs_edges",
    "bfs_layers",
    "descendants_at_distance",
    "pagerank",
    "degree_centrality",
    "in_degree_centrality",
    "out_degree_centrality",
    "label_propagation_communities",
    "asyn_lpa_communities",
    "fast_label_propagation_communities",
    "louvain_communities",
    "weakly_connected_components",
    "jaccard_coefficient",
    # graphs
    "Node",
    "Edge",
    "NeptuneGraph",
    "set_config_graph_id",
    # decorators
    "configure_if_nx_active",
    "BackendInterface",
    # property graph front-end
    "AthenaTableMetadata",
    "PropertyGraph",
    "PropertyGraphError",
    "PropertyGraphSchemaError",
    "PropertyGraphSyntaxError",
    "StaticTableMetadata",
    "parse_property_graph",
    "property_graph_to_sql",
    # instance management
    "validate_permissions",
    "create_na_instance",
    "create_na_instance_with_s3_import",
    "create_na_instance_from_snapshot",
    "delete_na_instance",
    "update_na_instance_size",
    "start_na_instance",
    "stop_na_instance",
    "create_graph_snapshot",
    "delete_graph_snapshot",
    "import_csv_from_s3",
    "export_csv_to_s3",
    "empty_s3_bucket",
    "validate_athena_query",
    "export_athena_table_to_s3",
    "create_csv_table_from_s3",
    "create_iceberg_table_from_table",
    "drop_athena_table",
    "get_athena_query_results",
    # session management
    "SessionManager",
    "CleanupTask",
]
