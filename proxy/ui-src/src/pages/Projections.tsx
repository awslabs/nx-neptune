import { useEffect, useState, useRef } from "react";
import { useSearchParams, NavLink } from "react-router";
import { projection, metadata, projectApi, graphActions, type Projection, type Project, type Inflight, type QueriesResponse } from "../api";
import { Card, Button, RefreshButton, ProgressBar } from "../components/ui";
import {
  TRANSIENT_POLL_MS,
  graphActionBlockedReason,
  isTransientStatus,
} from "../util/blocked";
import { usePageBridge } from "../assistant/context";
import { X, ExternalLink, Trash2, Square, Play, AlertTriangle, ChevronRight, ChevronDown, Download } from "lucide-react";
import { useNavigate } from "react-router";

export function Projections() {
  const [searchParams] = useSearchParams();
  const [projections, setProjections] = useState<Projection[]>([]);
  const [selected, setSelected] = useState<Projection | null>(null);
  const [selectedQueries, setSelectedQueries] = useState<QueriesResponse | null>(null);
  const [region, setRegion] = useState("");
  const [projects, setProjects] = useState<Map<string, Project>>(new Map());
  const [summaries, setSummaries] = useState<Map<string, { numNodes: number; numEdges: number }>>(new Map());
  const [graphStatuses, setGraphStatuses] = useState<Map<string, string>>(new Map());
  const [actionStates, setActionStates] = useState<Record<string, { actions: string[]; inflight: Inflight | null }>>({});
  const [alerts, setAlerts] = useState<{ graphId: string; graphName: string; message: string }[]>([]);
  const [archivedOpen, setArchivedOpen] = useState(false);
  const [exportDropdownOpen, setExportDropdownOpen] = useState(false);
  const exportDropdownRef = useRef<HTMLDivElement>(null);
  const inFlight = useRef(false);
  const navigate = useNavigate();
  const filterProjectId = searchParams.get("project");

  // Load the selected projection's node/edge queries for the detail panel.
  // Queries live in the dedicated queries endpoint, not on the Projection.
  useEffect(() => {
    if (!selected) {
      setSelectedQueries(null);
      return;
    }
    projection.getQueries(selected.id).then(setSelectedQueries).catch(() => setSelectedQueries(null));
  }, [selected]);

  useEffect(() => {
    load();
    metadata.config().then(c => setRegion(c.region));
    projectApi.list().then(list => setProjects(new Map(list.map(p => [p.id, p]))));
  }, []);

  async function load() {
    // One pass at a time. The poll fires every TRANSIENT_POLL_MS and this does
    // ~2+2N requests, several of them real graph queries that can take longer
    // than the interval, so overlapping passes resolve out of order.
    if (inFlight.current) return;
    inFlight.current = true;
    try {
      await loadOnce();
    } finally {
      inFlight.current = false;
    }
  }

  async function loadOnce() {
    const list = await projection.list();
    setProjections(list);
    // Fetch graph statuses and types. Awaited: the summary step below needs the
    // types. Only graphs confirmed as provisioned are summarized, so a failed
    // list call, a missing graph or an unknown type never wakes a session graph.
    const provisionedGraphs = new Set<string>();
    try {
      const { graphs } = await metadata.graphs();
      setGraphStatuses(new Map(graphs.map(g => [g.id, g.status])));
      for (const g of graphs) if (g.graph_type === "provisioned") provisionedGraphs.add(g.id);
    } catch {}
    // Fetch actions for projections with graphs
    for (const s of list) {
      if (s.graph_id) {
        graphActions.getActions(s.graph_id).then(r => {
          setActionStates(prev => ({ ...prev, [s.graph_id!]: { actions: r.actions, inflight: r.inflight } }));
          if (r.inflight?.error) {
            setAlerts(prev => {
              if (prev.some(a => a.graphId === s.graph_id)) return prev;
              return [...prev, { graphId: s.graph_id!, graphName: s.graph_name || s.graph_id!, message: r.inflight!.error! }];
            });
          }
        }).catch(() => {});
      }
    }
    // Fetch graph summaries for completed projections on confirmed provisioned graphs
    const entries: [string, { numNodes: number; numEdges: number }][] = [];
    await Promise.all(
      list.filter(p => p.graph_id && provisionedGraphs.has(p.graph_id!) && (p.status === "complete" || p.status === "importing")).map(async (p) => {
        try {
          const s = await metadata.graphSummary(p.graph_id!);
          entries.push([p.id, { numNodes: s.numNodes, numEdges: s.numEdges }]);
        } catch {}
      })
    );
    // Merge, don't replace. A summary call that fails — likely while its graph
    // is STOPPING, and swallowed above — is absent from `entries`, and replacing
    // the whole map made that row's counts vanish on the next poll. That is the
    // same "a background poll blanks the UI" bug this page is meant to avoid.
    setSummaries(prev => {
      const next = new Map(prev);
      for (const [id, summary] of entries) next.set(id, summary);
      return next;
    });
  }

  const allFiltered = filterProjectId
    ? projections.filter(s => s.project_id === filterProjectId)
    : projections;
  const active = allFiltered.filter(s => s.status !== "archived");
  const archived = allFiltered.filter(s => s.status === "archived");
  const projectName = filterProjectId ? projects.get(filterProjectId)?.name : null;

  // Fetch graph actions when selecting a projection that has a graph
  useEffect(() => {
    if (selected?.graph_id) {
      graphActions.getActions(selected.graph_id).then(r => {
        setActionStates(prev => ({ ...prev, [selected.graph_id!]: { actions: r.actions, inflight: r.inflight } }));
      }).catch(() => {});
    }
  }, [selected?.graph_id, graphStatuses]);

  async function performGraphAction(graphId: string, action: string, graphName: string) {
    if (action === "stop" && !confirm(`Stop graph ${graphName}? It will become unavailable until restarted.`)) return;
    if (action === "delete" && !confirm(`Delete graph ${graphName}? This cannot be undone.`)) return;
    try {
      await graphActions.perform(graphId, action);
      load();
    } catch (e: any) {
      setAlerts(prev => [...prev, { graphId, graphName, message: e.message || `Failed to ${action}` }]);
    }
  }

  async function archiveProjection(sessionId: string, name: string) {
    if (!confirm(`Delete graph for "${name}"? The projection config will be preserved.`)) return;
    try {
      await projection.deleteGraph(sessionId);
      load();
      window.dispatchEvent(new Event("projects-changed"));
    } catch (e: any) {
      setAlerts(prev => [...prev, { graphId: sessionId, graphName: name, message: e.message || "Failed to delete graph" }]);
    }
  }

  async function purgeProjection(sessionId: string, name: string) {
    if (!confirm(`Delete projection "${name}"? This cannot be undone.`)) return;
    try {
      await projection.delete(sessionId);
      if (selected?.id === sessionId) setSelected(null);
      load();
      window.dispatchEvent(new Event("projects-changed"));
    } catch (e: any) {
      setAlerts(prev => [...prev, { graphId: sessionId, graphName: name, message: e.message || "Failed to delete" }]);
    }
  }

  function dismissAlert(graphId: string) {
    setAlerts(prev => prev.filter(a => a.graphId !== graphId));
    graphActions.dismissInflight(graphId).catch(() => {});
  }

  // Expose this project's graphs to the assistant as per-graph Stop/Delete
  // Instance targets. performGraphAction owns confirmation + refresh. Jumps use
  // the project currently filtered in the URL.
  usePageBridge({
    page: "projections",
    graphTargets: allFiltered
      .filter(s => s.status !== "archived" && s.graph_id)
      .map(s => ({
        id: s.graph_id!,
        name: s.graph_name || s.graph_id!,
        status: graphStatuses.get(s.graph_id!) ?? "",
        actions: actionStates[s.graph_id!]?.actions ?? [],
      })),
    runGraphAction: (id, action) => {
      const t = allFiltered.find(s => s.graph_id === id);
      return performGraphAction(id, action, t?.graph_name || id);
    },
    jumpContext: { projectId: filterProjectId },
  });

  // Poll every 30s when any graph is in a transient state
  const hasTransient = [...graphStatuses.values()].some(s =>
    ["STOPPING", "STARTING", "DELETING", "CREATING"].includes(s)
  );

  // Close export dropdown on click outside
  useEffect(() => {
    function handleClick(e: MouseEvent) {
      if (exportDropdownRef.current && !exportDropdownRef.current.contains(e.target as Node)) {
        setExportDropdownOpen(false);
      }
    }
    document.addEventListener("mousedown", handleClick);
    return () => document.removeEventListener("mousedown", handleClick);
  }, []);

  useEffect(() => {
    if (!hasTransient) return;
    // 5s, not 30s: this only runs while a graph is mid-transition, and at 30s a
    // user who clicks Stop sees nothing change for half a minute and clicks again.
    const interval = setInterval(() => load(), TRANSIENT_POLL_MS);
    return () => clearInterval(interval);
  }, [hasTransient]);

  const statusStyle = (status: string) => {
    switch (status) {
      case "complete": return "bg-green-100 text-green-700";
      case "failed": return "bg-red-100 text-red-700";
      case "executing": case "importing": return "bg-blue-100 text-blue-700";
      case "deleting": return "bg-red-100 text-red-700";
      case "archived": return "bg-gray-100 text-gray-600";
      default: return "bg-gray-100 text-gray-700";
    }
  };

  const graphStatusStyle = (status: string) => {
    switch (status) {
      case "AVAILABLE": return "bg-green-100 text-green-700";
      case "STOPPED": return "bg-yellow-100 text-yellow-700";
      case "STOPPING": case "DELETING": return "bg-red-100 text-red-700";
      case "CREATING": case "STARTING": return "bg-blue-100 text-blue-700";
      default: return "bg-gray-100 text-gray-700";
    }
  };

  return (
    <div className="flex gap-4">
      <div className="flex-1 space-y-4">
        <div className="flex items-center justify-between pr-32">
          <h1 className="text-lg font-semibold">{projectName ? `${projectName} — Projections` : "Projections"}</h1>
          <div className="flex items-center gap-2">
            {filterProjectId && (
              <div className="relative" ref={exportDropdownRef}>
                <button
                  onClick={() => setExportDropdownOpen(!exportDropdownOpen)}
                  className="inline-flex items-center gap-1 rounded-md border border-gray-300 bg-white px-3 py-1.5 text-sm font-medium text-gray-700 shadow-sm hover:bg-gray-50"
                  title="Export project"
                >
                  <Download className="h-3.5 w-3.5" /> Export
                </button>
                {exportDropdownOpen && (
                  <div className="absolute right-0 z-10 mt-1 w-40 rounded-md border border-gray-200 bg-white py-1 shadow-lg">
                    <button
                      className="block w-full px-4 py-2 text-left text-sm text-gray-700 hover:bg-gray-100"
                      onClick={async () => {
                        setExportDropdownOpen(false);
                        try {
                          const data = await projectApi.export(filterProjectId);
                          const blob = new Blob([JSON.stringify(data, null, 2)], { type: "application/json" });
                          const url = URL.createObjectURL(blob);
                          const a = document.createElement("a");
                          a.href = url;
                          a.download = `${projectName || "project"}.json`;
                          a.click();
                          URL.revokeObjectURL(url);
                        } catch (e) {
                          console.error("Export failed", e);
                        }
                      }}
                    >
                      Download
                    </button>
                  </div>
                )}
              </div>
            )}
            {filterProjectId && projects.has(filterProjectId) && (
              <NavLink
                to={`/import?project=${filterProjectId}&t=${Date.now()}`}
                className="inline-flex items-center gap-1 rounded-md border border-gray-300 bg-white px-3 py-1.5 text-sm font-medium text-gray-700 shadow-sm hover:bg-gray-50"
              >+ New</NavLink>
            )}
            <RefreshButton onClick={load} />
          </div>
        </div>

      {/* Error Alerts */}
      {alerts.map((alert) => (
        <div key={alert.graphId} className="flex items-start gap-3 rounded-lg border border-red-200 bg-red-50 p-3">
          <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0 text-red-600" />
          <div className="flex-1 text-sm">
            <p className="font-medium text-red-800">Action failed on {alert.graphName}</p>
            <p className="text-red-700">{alert.message}</p>
          </div>
          <button onClick={() => dismissAlert(alert.graphId)} className="text-red-400 hover:text-red-600">
            <X className="h-4 w-4" />
          </button>
        </div>
      ))}

        {/* Active Projections */}
        <Card className="overflow-hidden p-0">
          <table className="w-full text-left text-sm">
            <thead className="border-b bg-gray-50">
              <tr>
                <th className="px-4 py-3 font-medium">Name</th>
                <th className="px-4 py-3 font-medium">Project</th>
                <th className="px-4 py-3 font-medium">Import Status</th>
                <th className="px-4 py-3 font-medium">Progress</th>
                <th className="px-4 py-3 font-medium">Created</th>
                <th className="px-4 py-3 font-medium">Graph Status</th>
                <th className="px-4 py-3 font-medium">Actions</th>
              </tr>
            </thead>
            <tbody>
              {active.length === 0 ? (
                <tr><td colSpan={7} className="px-4 py-6 text-center text-sm text-gray-500">No active projections</td></tr>
              ) : active.map((s) => {
                const graphStatus = s.graph_id ? graphStatuses.get(s.graph_id) : undefined;
                const state = s.graph_id ? actionStates[s.graph_id] : undefined;
                // null while unfetched or failed, so the reason says "checking"
                // rather than asserting the service refused the action.
                const actions = state ? state.actions : null;
                const isTransient = isTransientStatus(graphStatus);
                // One call per action, and `disabled` is derived from the same
                // result, so a control and its explanation cannot disagree.
                const reasonFor = (action: "explore" | "stop" | "start" | "delete-graph") =>
                  graphActionBlockedReason({
                    action,
                    graphId: s.graph_id,
                    graphStatus,
                    available: actions,
                    isTransient,
                    projectionStatus: s.status,
                  });
                const exploreBlocked = reasonFor("explore");
                const stopBlocked = reasonFor("stop");
                const startBlocked = reasonFor("start");
                const deleteGraphBlocked = reasonFor("delete-graph");

                return (
                <tr
                  key={s.id}
                  className={`cursor-pointer border-b last:border-0 hover:bg-gray-50 ${selected?.id === s.id ? "bg-blue-50" : ""}`}
                  onClick={() => setSelected(s)}
                  onDoubleClick={() => navigate(`/import?projection=${s.id}`)}
                >
                  <td className="px-4 py-3 font-medium">{s.graph_name || s.id.slice(0, 8)}</td>
                  <td className="px-4 py-3 text-gray-600">{s.project_id ? projects.get(s.project_id)?.name || "—" : "—"}</td>
                  <td className="px-4 py-3">
                    <span className={`inline-flex rounded-full px-2 py-0.5 text-xs font-medium ${statusStyle(s.status)}`}>{s.status}</span>
                  </td>
                  <td className="px-4 py-3">
                    <ProgressBar
                      value={s.progress}
                      label={s.step_label || s.step || undefined}
                      compact
                    />
                  </td>
                  <td className="px-4 py-3 text-gray-500">{new Date(s.created_at).toLocaleString()}</td>
                  <td className="px-4 py-3">
                    {graphStatus ? (
                      <span className={`inline-flex rounded-full px-2 py-0.5 text-xs font-medium ${graphStatusStyle(graphStatus)}`}>{graphStatus.toLowerCase()}</span>
                    ) : <span className="text-gray-400">—</span>}
                  </td>
                  <td className="px-4 py-3">
                    <div className="flex gap-1">
                      {/* Graph Explorer */}
                      <button
                        className="rounded p-1 text-gray-400 hover:bg-gray-100 hover:text-blue-600 disabled:opacity-30 disabled:hover:bg-transparent"
                        disabled={exploreBlocked !== null}
                        aria-label="Open in Graph Explorer"
                        title={exploreBlocked || "Open in Graph Explorer"}
                        onClick={(e) => {
                          e.stopPropagation();
                          const graphDbUrl = `https://${s.graph_id}.${region}.neptune-graph.amazonaws.com`;
                          const params = new URLSearchParams({
                            graphDbUrl,
                            queryEngine: "openCypher",
                            awsRegion: region,
                            serviceType: "neptune-graph",
                            name: s.graph_name || s.graph_id || "",
                          });
                          const geBase = (import.meta as any).env?.VITE_GRAPH_EXPLORER_URL || "https://localhost/explorer";
                          window.open(`${geBase}/#/connect?${params}`, "_blank");
                        }}
                      >
                        <ExternalLink className="h-4 w-4" />
                      </button>

                      {/* Stop */}
                      <button
                        className="rounded p-1 text-gray-400 hover:bg-gray-100 hover:text-amber-600 disabled:opacity-30 disabled:hover:bg-transparent"
                        disabled={stopBlocked !== null}
                        aria-label="Stop graph"
                        title={stopBlocked || "Stop graph"}
                        onClick={(e) => { e.stopPropagation(); performGraphAction(s.graph_id!, "stop", s.graph_name || s.graph_id!); }}
                      >
                        <Square className="h-4 w-4" />
                      </button>

                      {/* Start */}
                      <button
                        className="rounded p-1 text-gray-400 hover:bg-gray-100 hover:text-green-600 disabled:opacity-30 disabled:hover:bg-transparent"
                        disabled={startBlocked !== null}
                        aria-label="Start graph"
                        title={startBlocked || "Start graph"}
                        onClick={(e) => { e.stopPropagation(); performGraphAction(s.graph_id!, "start", s.graph_name || s.graph_id!); }}
                      >
                        <Play className="h-4 w-4" />
                      </button>

                      {/* Delete: X to discard draft, Trash2 to delete graph */}
                      {s.status === "draft" ? (
                        <button
                          className="rounded p-1 text-gray-400 hover:bg-gray-100 hover:text-red-600"
                          title="Discard draft"
                          onClick={(e) => { e.stopPropagation(); purgeProjection(s.id, s.graph_name || s.id.slice(0, 8)); }}
                        >
                          <X className="h-4 w-4" />
                        </button>
                      ) : (
                        <button
                          className="rounded p-1 text-gray-400 hover:bg-gray-100 hover:text-red-600 disabled:opacity-30 disabled:hover:bg-transparent"
                          disabled={deleteGraphBlocked !== null}
                          aria-label="Delete graph (archive projection)"
                          title={deleteGraphBlocked || "Delete graph (archive projection)"}
                          onClick={(e) => { e.stopPropagation(); archiveProjection(s.id, s.graph_name || s.id.slice(0, 8)); }}
                        >
                          <Trash2 className="h-4 w-4" />
                        </button>
                      )}
                    </div>
                  </td>
                </tr>
                );
              })}
            </tbody>
          </table>
        </Card>

        {/* Archived Projections (collapsible) */}
        <div>
          <button
            className="flex items-center gap-1 text-sm font-medium text-gray-600 hover:text-gray-900"
            onClick={() => setArchivedOpen(!archivedOpen)}
          >
            {archivedOpen ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
            Archived ({archived.length})
          </button>

          {archivedOpen && (
            <Card className="mt-2 overflow-hidden p-0">
              <table className="w-full text-left text-sm">
                <thead className="border-b bg-gray-50">
                  <tr>
                    <th className="px-4 py-3 font-medium">Name</th>
                    <th className="px-4 py-3 font-medium">Project</th>
                    <th className="px-4 py-3 font-medium">Import Status</th>
                    <th className="px-4 py-3 font-medium">Progress</th>
                    <th className="px-4 py-3 font-medium">Created</th>
                    <th className="px-4 py-3 font-medium">Graph Status</th>
                    <th className="px-4 py-3 font-medium">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {archived.length === 0 ? (
                    <tr><td colSpan={7} className="px-4 py-6 text-center text-sm text-gray-500">No archived projections</td></tr>
                  ) : archived.map((s) => (
                    <tr
                      key={s.id}
                      className={`cursor-pointer border-b last:border-0 hover:bg-gray-50 ${selected?.id === s.id ? "bg-blue-50" : ""}`}
                      onClick={() => setSelected(s)}
                      onDoubleClick={() => navigate(`/import?projection=${s.id}`)}
                    >
                      <td className="px-4 py-3 font-medium text-gray-500">{s.graph_name || s.id.slice(0, 8)}</td>
                      <td className="px-4 py-3 text-gray-500">{s.project_id ? projects.get(s.project_id)?.name || "—" : "—"}</td>
                      <td className="px-4 py-3">
                        <span className="inline-flex rounded-full bg-gray-100 px-2 py-0.5 text-xs font-medium text-gray-600">archived</span>
                      </td>
                      <td className="px-4 py-3 text-gray-400">—</td>
                      <td className="px-4 py-3 text-gray-500">{new Date(s.created_at).toLocaleString()}</td>
                      <td className="px-4 py-3"><span className="text-gray-400">—</span></td>
                      <td className="px-4 py-3">
                        <button
                          className="rounded-md border border-red-200 px-2 py-1 text-xs font-medium text-red-600 hover:bg-red-50 hover:border-red-300"
                          onClick={(e) => { e.stopPropagation(); purgeProjection(s.id, s.graph_name || s.id.slice(0, 8)); }}
                        >
                          Delete projection job
                        </button>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </Card>
          )}
        </div>
      </div>

      {/* Detail Panel */}
      {selected && (
        <Card className="w-80 shrink-0 space-y-3 self-start">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold">{selected.graph_name || selected.id.slice(0, 8)}</h2>
            <button onClick={() => setSelected(null)} className="text-gray-400 hover:text-gray-600"><X className="h-4 w-4" /></button>
          </div>
          <div className="space-y-2 text-sm">
            {selected.project_id && <div><span className="text-gray-500">Project:</span> {projects.get(selected.project_id)?.name || selected.project_id}</div>}
            <div><span className="text-gray-500">Catalog:</span> {selected.catalog || "—"}</div>
            <div><span className="text-gray-500">Database:</span> {selected.database || "—"}</div>
            <div>
              <span className="text-gray-500">Node Query:</span>
              <pre className="mt-1 overflow-auto rounded bg-gray-50 p-2 font-mono text-xs">{selectedQueries?.node_queries.map((q) => q.sql).join("\n\n") || "—"}</pre>
            </div>
            <div>
              <span className="text-gray-500">Edge Query:</span>
              <pre className="mt-1 overflow-auto rounded bg-gray-50 p-2 font-mono text-xs">{selectedQueries?.edge_queries.map((q) => q.sql).join("\n\n") || "—"}</pre>
            </div>
            <div><span className="text-gray-500">S3 Bucket:</span> {selected.s3_staging_bucket || "—"}</div>
            <div><span className="text-gray-500">Graph ID:</span> {selected.graph_id || "—"}</div>
            {selected.graph_id && graphStatuses.get(selected.graph_id) && (
              <div><span className="text-gray-500">Graph Status:</span>{" "}
                <span className={`inline-flex rounded-full px-2 py-0.5 text-xs font-medium ${graphStatusStyle(graphStatuses.get(selected.graph_id)!)}`}>
                  {graphStatuses.get(selected.graph_id)!.toLowerCase()}
                </span>
              </div>
            )}
            {summaries.get(selected.id) && (
              <>
                <div><span className="text-gray-500">Nodes:</span> {summaries.get(selected.id)!.numNodes.toLocaleString()}</div>
                <div><span className="text-gray-500">Edges:</span> {summaries.get(selected.id)!.numEdges.toLocaleString()}</div>
              </>
            )}
            {selected.error && (
              <div>
                <span className="text-gray-500">Error:</span>
                <p className="mt-1 rounded bg-red-50 p-2 text-xs text-red-700">{selected.error}</p>
              </div>
            )}
          </div>
          {selected.status === "complete" ? (
            <Button variant="secondary" className="w-full" onClick={() => navigate(`/details?projection=${selected.id}`)}>
              Open Details
            </Button>
          ) : (
            <Button variant="secondary" className="w-full" onClick={() => navigate(`/import?projection=${selected.id}`)}>
              Open in Import
            </Button>
          )}
          {selected.graph_id && selected.status !== "archived" && (
            <>
              <Button variant="ghost" className="w-full" onClick={() => {
                const graphDbUrl = `https://${selected.graph_id}.${region}.neptune-graph.amazonaws.com`;
                const params = new URLSearchParams({
                  graphDbUrl,
                  queryEngine: "openCypher",
                  awsRegion: region,
                  serviceType: "neptune-graph",
                  name: selected.graph_name || selected.graph_id || "",
                } as Record<string, string>);
                const geBase = (import.meta as any).env?.VITE_GRAPH_EXPLORER_URL || "https://localhost/explorer";
                window.open(`${geBase}/#/connect?${params}`, "_blank");
              }}>
                <ExternalLink className="h-3 w-3" /> Open in Graph Explorer
              </Button>
              <div className="flex gap-2">
                <Button
                  variant="secondary"
                  className="flex-1"
                  disabled={!actionStates[selected.graph_id]?.actions.includes("stop")}
                  onClick={() => performGraphAction(selected.graph_id!, "stop", selected.graph_name || selected.graph_id!)}
                >
                  <Square className="h-3 w-3" /> Stop
                </Button>
                <Button
                  variant="secondary"
                  className="flex-1"
                  disabled={!actionStates[selected.graph_id]?.actions.includes("start")}
                  onClick={() => performGraphAction(selected.graph_id!, "start", selected.graph_name || selected.graph_id!)}
                >
                  <Play className="h-3 w-3" /> Start
                </Button>
                <Button
                  variant="ghost"
                  className="flex-1 text-red-600 hover:text-red-700"
                  onClick={() => archiveProjection(selected.id, selected.graph_name || selected.id.slice(0, 8))}
                >
                  <Trash2 className="h-3 w-3" /> Delete
                </Button>
              </div>
            </>
          )}
          {selected.status === "archived" && (
            <Button
              variant="ghost"
              className="w-full text-red-600 hover:text-red-700"
              onClick={() => purgeProjection(selected.id, selected.graph_name || selected.id.slice(0, 8))}
            >
              Delete projection job
            </Button>
          )}
          {selected.graph_id && actionStates[selected.graph_id]?.inflight?.error && (
            <div className="flex items-start gap-2 rounded border border-red-200 bg-red-50 p-2 text-xs text-red-700">
              <AlertTriangle className="mt-0.5 h-3 w-3 flex-shrink-0" />
              <span>{actionStates[selected.graph_id]!.inflight!.error}</span>
            </div>
          )}
        </Card>
      )}
    </div>
  );
}
