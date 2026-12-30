import { useEffect, useMemo, useState, useCallback, useRef } from "react";
import { useSearchParams } from "react-router";
import { metadata, projection, projectApi, type Projection, type ProjectionStatus, type Project, type NodeQueryInput, type EdgeQueryInput } from "../api";
import { SearchSelect, Button, Select, ProgressBar, Card, RefreshButton, ErrorAlert, Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui";
import { executeBlockedReason, previewBlockedReason } from "../util/blocked";
import { Play, CheckCircle, Eye, Wand2, ChevronRight, Plus, Trash2, AlertTriangle, Info } from "lucide-react";

const DEFAULT_MEMORY_SIZES = [16, 32, 64, 128, 256, 512, 1024, 2048, 4096];

type UiNodeQuery = NodeQueryInput & { failed?: boolean };
type UiEdgeQuery = EdgeQueryInput & { failed?: boolean };

const stripUi = <T extends { failed?: boolean }>(qs: T[]) => qs.map(({ failed, ...q }) => q);

function persistQueries(id: string, nq: UiNodeQuery[], eq: UiEdgeQuery[]) {
  return projection.saveQueries(id, { node_queries: stripUi(nq), edge_queries: stripUi(eq) });
}

const NA_GRAPH_NAME_MAX_LENGTH = 63;
const SESSION_SUFFIX_LENGTH = 37;
const GRAPH_NAME_MIN_LENGTH = 3;
const GRAPH_NAME_CHARS = /^[a-z0-9]+(-[a-z0-9]+)*$/;

function graphNameMaxLength(prefix: string | null): number | null {
  if (prefix === null) return null;
  return NA_GRAPH_NAME_MAX_LENGTH - prefix.length - SESSION_SUFFIX_LENGTH;
}

function graphNameError(name: string, prefix: string | null): string | null {
  const max = graphNameMaxLength(prefix);
  if (max !== null && max < GRAPH_NAME_MIN_LENGTH) {
    return `The graph name prefix "${prefix}" is too long to leave room for a name. Shorten GRAPH_PREFIX.`;
  }
  if (!name) return null;
  if (max !== null && name.length > max) {
    return `The graph name is too long.`;
  }
  if (name.length < GRAPH_NAME_MIN_LENGTH) {
    return `Graph name must be at least ${GRAPH_NAME_MIN_LENGTH} characters.`;
  }
  if (!GRAPH_NAME_CHARS.test(name)) {
    return "Use lowercase letters, digits and single hyphens, without a hyphen at the start or end.";
  }
  return null;
}

// Neptune Analytics accepts a vector search dimension from 1 to 65536.
const VECTOR_DIMENSION_MAX = 65536;

function vectorDimensionProblem(text: string): string | null {
  const t = text.trim();
  if (!t) return null;
  if (!/^\d+$/.test(t)) return "Enter a whole number, or leave blank.";
  const n = Number(t);
  if (n < 1 || n > VECTOR_DIMENSION_MAX) return `Must be between 1 and ${VECTOR_DIMENSION_MAX}.`;
  return null;
}

export function Import() {
  const [searchParams] = useSearchParams();

  // --- Metadata state ---
  const [catalogs, setCatalogs] = useState<{ name: string; status: string }[]>([]);
  const [databases, setDatabases] = useState<string[]>([]);
  const [buckets, setBuckets] = useState<string[]>([]);
  const [bucketsLoading, setBucketsLoading] = useState(true);
  const [bucketsError, setBucketsError] = useState<string | null>(null);
  // Built once per list, not on every render: the list can be long.
  const bucketItems = useMemo(() => buckets.map((b) => `s3://${b}/`), [buckets]);
  const [sessionSizes, setSessionSizes] = useState<number[]>([]);
  // Shown until the proxy reports the sizes it supports, and kept if it cannot.
  const [memorySizes, setMemorySizes] = useState<number[]>(DEFAULT_MEMORY_SIZES);
  const [dbLoading, setDbLoading] = useState(false);
  const [dbError, setDbError] = useState<string | null>(null);

  // --- Project state ---
  const [projects, setProjects] = useState<Project[]>([]);
  const [projectId, setProjectId] = useState<string>("");

  // --- Form state ---
  const [catalog, setCatalog] = useState("AwsDataCatalog");
  const [database, setDatabase] = useState("");
  const [propertyGraph, setPropertyGraph] = useState("");
  const [pgqOpen, setPgqOpen] = useState(true);
  // Optional settings stay collapsed unless one is already set.
  const [optionalOpen, setOptionalOpen] = useState(false);
  const [nodeEdgeOpen, setNodeEdgeOpen] = useState(false);
  const [translateValidated, setTranslateValidated] = useState(false);
  const [translateError, setTranslateError] = useState<string | null>(null);
  const [bucket, setBucket] = useState("");
  const [graphName, setGraphName] = useState("");
  const [graphPrefix, setGraphPrefix] = useState<string | null>(null);
  const [graphMemoryGb, setGraphMemoryGb] = useState(16);
  // Embedding dimension for vector search, as typed. Blank means no vector search.
  const [vectorDimension, setVectorDimension] = useState("");
  const vectorDimensionError = vectorDimensionProblem(vectorDimension);
  // What is saved: null for blank, the number when valid. An invalid entry keeps
  // the last saved value (undefined leaves the field unchanged on update).
  const vectorDimensionValue: number | null | undefined = !vectorDimension.trim()
    ? null
    : vectorDimensionError
      ? undefined
      : Number(vectorDimension);

  // --- Multi-query state ---
  const [nodeQueries, setNodeQueries] = useState<UiNodeQuery[]>([{ sql: "" }]);
  const [edgeQueries, setEdgeQueries] = useState<UiEdgeQuery[]>([{ sql: "" }]);

  // --- Projection state ---
  const [projectionsList, setProjectionsList] = useState<Projection[]>([]);
  const [currentId, setCurrentId] = useState<string | null>(null);
  const [status, setStatus] = useState<ProjectionStatus | null>(null);
  const [polling, setPolling] = useState(false);

  // --- Validation/Preview ---
  const [checks, setChecks] = useState<{ check: string; passed: boolean; message?: string }[]>([]);
  const [checksSource, setChecksSource] = useState<"resources" | "queries" | null>(null);
  const [preview, setPreview] = useState<{ columns: string[]; rows: string[][] }[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState<string | null>(null);

  // The vector dimension is fixed when a graph is created, so lock it once one exists.
  const hasGraph = !!projectionsList.find((p) => p.id === currentId)?.graph_id;

  const graphNameMax = graphNameMaxLength(graphPrefix);
  const graphNameErrorText = graphNameError(graphName, graphPrefix);

  // --- Load metadata ---
  useEffect(() => {
    metadata.catalogs().then((d) => setCatalogs(d.catalogs));
    metadata.buckets()
      .then((d) => setBuckets(d.buckets))
      .catch((e) => setBucketsError(`Could not load buckets: ${e.message}`))
      .finally(() => setBucketsLoading(false));
    metadata.config().then((c) => {
      setGraphPrefix(c.graph_prefix);
      // An older proxy does not send the size lists; keep the defaults then.
      if (c.session_memory_sizes) setSessionSizes(c.session_memory_sizes);
      if (c.memory_sizes) setMemorySizes(c.memory_sizes);
    }).catch(() => {});
    projectApi.list().then(setProjects);
    loadProjections().then(() => {
      const projectionId = searchParams.get("projection");
      if (projectionId) {
        projection.get(projectionId).then(loadProjection);
      }
    });
    const wsParam = searchParams.get("project");
    if (wsParam) setProjectId(wsParam);
  }, []);

  useEffect(() => {
    const wsParam = searchParams.get("project");
    const projectionId = searchParams.get("projection");
    if (wsParam) {
      setProjectId(wsParam);
      if (!projectionId) {
        resetForm();
      }
    }
    if (projectionId) {
      projection.get(projectionId).then(loadProjection);
    }
  }, [searchParams]);

  useEffect(() => {
    // Ignore a response for a catalog that is no longer selected, so a slow
    // (e.g. federated) catalog can't overwrite the current list.
    let stale = false;
    setDbLoading(true);
    setDbError(null);
    metadata.databases(catalog)
      .then((d) => { if (!stale) setDatabases(d.databases); })
      .catch((e) => {
        if (stale) return;
        setDatabases([]);
        setDbError(`Could not load databases for ${catalog}: ${e.message}`);
      })
      .finally(() => { if (!stale) setDbLoading(false); });
    return () => { stale = true; };
  }, [catalog]);

  function resetForm() {
    setCurrentId(null);
    setStatus(null);
    setPolling(false);
    setChecks([]);
    setTranslateError(null);
    setPreview(null);
    setError(null);
    setCatalog("AwsDataCatalog");
    setDatabase("");
    setNodeQueries([{ sql: "" }]);
    setEdgeQueries([{ sql: "" }]);
    setBucket("");
    setGraphName("");
    setGraphMemoryGb(16);
    setVectorDimension("");
    setOptionalOpen(false);
  }

  async function loadProjections() {
    const list = await projection.list();
    setProjectionsList(list);
  }

  // --- Projection management ---

  // Auto-create projection once user starts filling the form, then auto-save config on changes
  const configTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const creatingRef = useRef(false);

  useEffect(() => {
    const hasContent = database || bucket || graphName || propertyGraph.trim() || nodeQueries.some(q => q.sql.trim()) || edgeQueries.some(q => q.sql.trim());
    if (!hasContent) return;

    const data = {
      catalog,
      database,
      property_graph: propertyGraph || undefined,
      s3_staging_bucket: bucket,
      graph_name: graphName || undefined,
      graph_memory_gb: graphMemoryGb,
      vector_dimension: vectorDimensionValue,
      project_id: projectId || undefined,
    };

    if (!currentId) {
      // First time — create (guard against double-fire before currentId lands)
      if (creatingRef.current) return;
      creatingRef.current = true;
      projection.create(data)
        .then((p) => {
          setCurrentId(p.id);
          loadProjections();
          window.dispatchEvent(new Event("projects-changed"));
        })
        .finally(() => { creatingRef.current = false; });
    } else {
      // Subsequent changes — debounced update
      if (configTimer.current) clearTimeout(configTimer.current);
      configTimer.current = setTimeout(() => {
        projection.update(currentId, data);
      }, 1000);
    }
  }, [catalog, database, propertyGraph, bucket, graphName, graphMemoryGb, vectorDimensionValue, projectId]);

  async function ensureProjection(): Promise<string> {
    if (!projectId) {
      throw new Error("No project selected. Open Import from a project to continue.");
    }
    const data = {
      catalog,
      database,
      property_graph: propertyGraph || undefined,
      s3_staging_bucket: bucket,
      graph_name: graphName || undefined,
      graph_memory_gb: graphMemoryGb,
      vector_dimension: vectorDimensionValue,
      project_id: projectId || undefined,
    };
    if (currentId) {
      await projection.update(currentId, data);
      await persistQueries(currentId, nodeQueries, edgeQueries);
      return currentId;
    }
    const p = await projection.create(data);
    setCurrentId(p.id);
    await persistQueries(p.id, nodeQueries, edgeQueries);
    await loadProjections();
    window.dispatchEvent(new Event("projects-changed"));
    return p.id;
  }

  function loadProjection(p: Projection) {
    setCurrentId(p.id);
    if (p.project_id) setProjectId(p.project_id);
    if (p.catalog) setCatalog(p.catalog);
    if (p.database) setDatabase(p.database);
    if (p.property_graph) { setPropertyGraph(p.property_graph); setPgqOpen(true); }
    if (p.s3_staging_bucket) setBucket(p.s3_staging_bucket);
    if (p.graph_name) setGraphName(p.graph_name);
    if (p.graph_memory_gb) setGraphMemoryGb(p.graph_memory_gb);
    setVectorDimension(p.vector_dimension ? String(p.vector_dimension) : "");
    if (p.vector_dimension) setOptionalOpen(true);
    setChecks([]);
    setTranslateError(null);
    setPreview(null);
    setError(null);

    // Load multi-queries
    projection.getQueries(p.id).then((res) => {
      if (res.node_queries.length > 0) setNodeQueries(res.node_queries.map((q) => ({ id: q.id, sql: q.sql })));
      else setNodeQueries([{ sql: "" }]);

      if (res.edge_queries.length > 0) setEdgeQueries(res.edge_queries.map((q) => ({ id: q.id, sql: q.sql })));
      else setEdgeQueries([{ sql: "" }]);
    });

    if (p.status === "executing") startPolling(p.id);
    else if (p.status === "complete") {
      setStatus({ id: p.id, status: "complete", progress: 100, graph_endpoint: p.graph_endpoint });
    } else {
      setStatus(null);
      setPolling(false);
    }
  }

  // --- Query management ---
  const saveTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  function saveCurrentQueries() {
    if (!currentId) return;
    persistQueries(currentId, nodeQueries, edgeQueries);
  }

  function scheduleSave(nq: UiNodeQuery[], eq: UiEdgeQuery[], id?: string) {
    const targetId = id ?? currentId;
    if (!targetId) return;
    if (saveTimer.current) clearTimeout(saveTimer.current);
    saveTimer.current = setTimeout(() => {
      persistQueries(targetId, nq, eq);
    }, 1000);
  }

  function updateNodeQuery(index: number, sql: string) {
    setTranslateValidated(false);
    const updated = nodeQueries.map((q, i) => (i === index ? { ...q, sql, failed: undefined } : q));
    setNodeQueries(updated);
    scheduleSave(updated, edgeQueries);
  }
  function addNodeQuery() {
    setNodeQueries((prev) => [...prev, { sql: "" }]);
  }
  function removeNodeQuery(index: number) {
    setTranslateValidated(false);
    const updated = nodeQueries.filter((_, i) => i !== index);
    setNodeQueries(updated);
    if (currentId) persistQueries(currentId, updated, edgeQueries);
  }

  function updateEdgeQuery(index: number, updates: Partial<EdgeQueryInput>) {
    setTranslateValidated(false);
    const updated = edgeQueries.map((q, i) => (i === index ? { ...q, ...updates, failed: undefined } : q));
    setEdgeQueries(updated);
    scheduleSave(nodeQueries, updated);
  }
  function addEdgeQuery() {
    setEdgeQueries((prev) => [...prev, { sql: "" }]);
  }
  function removeEdgeQuery(index: number) {
    setTranslateValidated(false);
    const updated = edgeQueries.filter((_, i) => i !== index);
    setEdgeQueries(updated);
    if (currentId) persistQueries(currentId, nodeQueries, updated);
  }

  // --- Actions ---
  function markFailures(results: { check: string; passed: boolean }[]) {
    const failed = new Set(results.filter((c) => !c.passed).map((c) => c.check));
    setNodeQueries((prev) => prev.map((q, i) => ({ ...q, failed: failed.has(`node_query_${i + 1}`) || undefined })));
    setEdgeQueries((prev) => prev.map((q, i) => ({ ...q, failed: failed.has(`edge_query_${i + 1}`) || undefined })));
  }

  function missingFields() {
    const missing: { check: string; passed: boolean; message?: string }[] = [];
    if (!bucket) missing.push({ check: "S3 staging bucket", passed: false, message: "No S3 staging bucket selected." });
    if (!catalog) missing.push({ check: "Athena catalog", passed: false, message: "No Athena catalog selected." });
    if (!database) missing.push({ check: "Athena database", passed: false, message: "No Athena database selected." });
    const nameError = graphNameError(graphName, graphPrefix);
    if (!graphName.trim()) missing.push({ check: "Graph name", passed: false, message: "No graph name set." });
    else if (graphPrefix === null) missing.push({ check: "Graph name", passed: false, message: "Proxy configuration not loaded yet. Try again." });
    else if (nameError) missing.push({ check: "Graph name", passed: false, message: nameError });
    return missing;
  }

  async function handleValidate() {
    setChecks([]);
    setPreview(null);
    setError(null);
    setChecksSource("resources");
    const missing = missingFields();
    if (missing.length > 0) {
      setChecks(missing);
      return;
    }
    setLoading("validate");
    try {
      const id = await ensureProjection();
      const res = await projection.validate(id);
      setChecks(res.checks);
    } catch (e: any) { setError(e.message); } finally { setLoading(null); }
  }

  async function handleValidateQuery() {
    setChecks([]);
    setPreview(null);
    setError(null);
    setChecksSource("queries");
    setLoading("validate-query");
    try {
      const id = await ensureProjection();
      const res = await projection.validateQuery(id);
      setChecks(res.checks);
      markFailures(res.checks);
    } catch (e: any) { setError(e.message); } finally { setLoading(null); }
  }

  async function handleTranslate() {
    setTranslateValidated(false);
    setChecks([]);
    setPreview(null);
    setError(null);
    setTranslateError(null);
    setLoading("translate");
    try {
      const id = await ensureProjection();
      const res = await projection.translate(id, propertyGraph);
      if (res.error) { setTranslateError(res.error); return; }
      const nodes = (res.node_queries ?? []).map((sql) => ({ sql }));
      const edges = (res.edge_queries ?? []).map((sql) => ({ sql }));
      const nq = nodes.length ? nodes : [{ sql: "" }];
      const eq = edges.length ? edges : [{ sql: "" }];
      setNodeQueries(nq);
      setEdgeQueries(eq);
      if (saveTimer.current) clearTimeout(saveTimer.current);
      await persistQueries(id, nq, eq);
      setLoading("translate-validate");
      try {
        const check = await projection.validateQuery(id);
        setChecksSource("queries");
        setChecks(check.checks);
        markFailures(check.checks);
        if (check.checks.some((c) => !c.passed)) setNodeEdgeOpen(true);
        else setTranslateValidated(true);
      } catch (e: any) {
        setTranslateError(e.message);
        setNodeEdgeOpen(true);
      }
    } catch (e: any) { setTranslateError(e.message); } finally { setLoading(null); }
  }

  async function handlePreview() {
    setChecks([]);
    setPreview(null);
    setError(null);
    setLoading("preview");
    try {
      const id = await ensureProjection();
      const res = await projection.preview(id, 10);
      if (res.error) setError(res.error);
      else setPreview(res.results);
    } catch (e: any) { setError(e.message); } finally { setLoading(null); }
  }

  async function handleExecute() {
    setError(null);
    const missing = missingFields();
    if (missing.length > 0) {
      setChecksSource("resources");
      setChecks(missing);
      return;
    }
    if (vectorDimensionError) {
      setOptionalOpen(true);
      setError(`Vector Dimension: ${vectorDimensionError}`);
      return;
    }
    setLoading("execute");
    try {
      const id = await ensureProjection();
      await projection.execute(id);
      startPolling(id);
    } catch (e: any) {
      setError(e.message);
    } finally { setLoading(null); }
  }

  // --- Polling ---
  const startPolling = useCallback((id: string) => {
    setPolling(true);
    const interval = setInterval(async () => {
      const s = await projection.status(id);
      setStatus(s);
      if (s.status === "complete" || s.status === "failed") {
        clearInterval(interval);
        setPolling(false);
        if (s.error) setError(s.error);
        // Reload so the list shows the new graph_id, which locks Vector Dimension.
        loadProjections();
      }
    }, 5000);
  }, []);

  const hasQueries = nodeQueries.some((q) => q.sql.trim()) || edgeQueries.some((q) => q.sql.trim());

  // `loading` is a phase name or null; name the boolean once instead of
  // coercing it at each of the six places that ask.
  const busy = !!loading;

  // Why Preview/Execute are unavailable. The `disabled` expressions below are
  // `=== null` checks on these, so a control and its explanation are one rule
  // rather than two copies that can drift.
  const executeBlocked = executeBlockedReason({ polling, loading: busy, hasQueries });
  // Preview does not start an import, so a running one does not block it.
  const previewBlocked = previewBlockedReason({ loading: busy, hasQueries });

  function renderChecks(source: "resources" | "queries") {
    if (checksSource !== source || checks.length === 0) return null;
    return (
      <ul className="mt-2 space-y-1">
        {checks.map((c, i) => (
          <li key={i} className="flex items-center gap-2 text-sm">
            <span className={c.passed ? "text-green-600" : "text-red-600"}>{c.passed ? "✓" : "✗"}</span>
            <span className="font-medium">{c.check}</span>
            {c.message && <span className="text-gray-500">— {c.message}</span>}
          </li>
        ))}
      </ul>
    );
  }

  return (
    <div className="mx-auto max-w-3xl space-y-6">
      <div className="flex items-center justify-between">
        <h1 className="text-lg font-semibold">Import</h1>
        <div className="flex items-center gap-2">
          <Select
            className="w-56"
            value={currentId || ""}
            onChange={(e) => {
              const id = e.target.value;
              if (!id) { setCurrentId(null); setStatus(null); setChecks([]); setPreview(null); return; }
              const s = projectionsList.find((s) => s.id === id);
              if (s) loadProjection(s);
            }}
          >
            <option value="">+ New projection</option>
            {projectionsList.map((s) => (
              <option key={s.id} value={s.id}>{s.graph_name || s.id.slice(0, 8)} ({s.status})</option>
            ))}
          </Select>
          <RefreshButton onClick={loadProjections} />
        </div>
      </div>

      <Card>
        <div className="space-y-4">
          <label className="block space-y-1">
              <span className="text-sm font-medium text-gray-700">Project</span>
              <Select
                className="flex-1"
                value={projectId}
                disabled
              >
                <option value="" disabled>Select a project</option>
                {projects.map((ws) => (
                  <option key={ws.id} value={ws.id}>{ws.name}</option>
                ))}
              </Select>
            </label>
          <label className="block space-y-1">
            <span className="text-sm font-medium text-gray-700">Copy config from</span>
            <Select
              value=""
              onChange={(e) => {
                const s = projectionsList.find((s) => s.id === e.target.value);
                if (!s) return;
                if (s.catalog) setCatalog(s.catalog);
                if (s.database) setDatabase(s.database);
                if (s.s3_staging_bucket) setBucket(s.s3_staging_bucket);
                if (s.graph_memory_gb) setGraphMemoryGb(s.graph_memory_gb);
                setVectorDimension(s.vector_dimension ? String(s.vector_dimension) : "");
                if (s.vector_dimension) setOptionalOpen(true);
                // Load queries from source projection
                projection.getQueries(s.id).then((res) => {
                  if (res.node_queries.length > 0) setNodeQueries(res.node_queries.map((q) => ({ sql: q.sql })));
                  if (res.edge_queries.length > 0) setEdgeQueries(res.edge_queries.map((q) => ({ sql: q.sql })));
                });
              }}
            >
              <option value="">Select a projection...</option>
              {(projectId ? projectionsList.filter(s => s.project_id === projectId) : projectionsList).map((s) => (
                <option key={s.id} value={s.id}>{s.graph_name || s.id.slice(0, 8)}</option>
              ))}
            </Select>
          </label>
          <div className="grid grid-cols-2 gap-4">
            <label className="space-y-1">
              <span className="text-sm font-medium text-gray-700">Catalog</span>
              <Select value={catalog} onChange={(e) => setCatalog(e.target.value)}>
                {catalogs.map((c) => <option key={c.name} value={c.name}>{c.name}</option>)}
              </Select>
            </label>
            <div className="space-y-1">
              <label htmlFor="database" className="block text-sm font-medium text-gray-700">Database</label>
              <SearchSelect
                id="database"
                value={database}
                onValueChange={setDatabase}
                items={databases}
                placeholder={dbLoading ? "Loading..." : "Select database..."}
                disabled={dbLoading}
                aria-invalid={!!dbError}
                aria-describedby="database-error"
              />
              <span id="database-error" className="text-xs text-red-600" aria-live="polite">{dbError}</span>
            </div>
          </div>

          <div className="grid grid-cols-3 gap-4">
            <div className="space-y-1">
              <label htmlFor="staging-bucket" className="block text-sm font-medium text-gray-700">S3 Staging Bucket</label>
              <SearchSelect
                id="staging-bucket"
                value={bucket}
                onValueChange={setBucket}
                items={bucketItems}
                placeholder={bucketsLoading ? "Loading..." : "Select bucket..."}
                disabled={bucketsLoading}
                emptyText={buckets.length === 0 ? "No buckets found" : "No matches"}
                aria-invalid={!!bucketsError}
                aria-describedby="bucket-error"
              />
              <span id="bucket-error" className="text-xs text-red-600" aria-live="polite">{bucketsError}</span>
            </div>
            <label className="space-y-1">
              <span className="flex items-center gap-1 text-sm font-medium text-gray-700">
                Memory (NCU)
                {sessionSizes.includes(graphMemoryGb) && (
                  <span title="Graph session: scales to zero when idle.">
                    <Info className="h-3.5 w-3.5 text-gray-400" aria-label="Graph session info" />
                  </span>
                )}
              </span>
              <Select
                value={graphMemoryGb}
                onChange={(e) => setGraphMemoryGb(Number(e.target.value))}
              >
                {memorySizes.map((size) => (
                  <option key={size} value={size}>
                    {sessionSizes.includes(size) ? `${size} NCU \u26A1` : `${size} NCU`}
                  </option>
                ))}
              </Select>
              {graphMemoryGb > 1024 && (
                <p className="flex items-center gap-1 text-xs text-amber-700">
                  <AlertTriangle className="h-3.5 w-3.5 flex-shrink-0" />
                  This m-NCU size may not be available unless requested.
                </p>
              )}
            </label>
            <label className="space-y-1">
              <span className="text-sm font-medium text-gray-700">Graph Name</span>
              <input
                className={`w-full rounded-md border px-3 py-2 text-sm shadow-sm focus:ring-1 ${graphNameErrorText ? "border-red-500 focus:border-red-500 focus:ring-red-500" : "border-gray-300 focus:border-blue-500 focus:ring-blue-500"}`}
                placeholder="my-graph"
                value={graphName}
                onChange={(e) => setGraphName(e.target.value)}
                aria-invalid={!!graphNameErrorText}
                aria-describedby="graph-name-help"
              />
              <span id="graph-name-help" className="flex justify-between gap-2 text-xs">
                <span className="text-red-600" aria-live="polite">{graphNameErrorText}</span>
                {graphNameMax !== null && (
                  <span className={graphName.length > graphNameMax ? "text-red-600" : "text-gray-500"}>
                    {graphName.length}/{graphNameMax}
                  </span>
                )}
              </span>
            </label>
          </div>
          {/* Optional configuration (collapsed by default) */}
          <div className="rounded-md border border-gray-200">
            <button
              type="button"
              onClick={() => setOptionalOpen((o) => !o)}
              aria-expanded={optionalOpen}
              className="flex w-full items-center gap-2 px-3 py-2 text-left text-sm font-medium text-gray-700 hover:bg-gray-50"
            >
              <ChevronRight className={`h-4 w-4 transition-transform ${optionalOpen ? "rotate-90" : ""}`} />
              Optional Configuration
            </button>
            {optionalOpen && (
              <div className="space-y-4 border-t border-gray-200 p-3">
                <label className="block space-y-1">
                  <span className="text-sm font-medium text-gray-700">Vector Dimension</span>
                  <input
                    className={`w-full rounded-md border px-3 py-2 text-sm shadow-sm focus:ring-1 disabled:bg-gray-100 disabled:text-gray-500 ${vectorDimensionError ? "border-red-500 focus:border-red-500 focus:ring-red-500" : "border-gray-300 focus:border-blue-500 focus:ring-blue-500"}`}
                    inputMode="numeric"
                    placeholder="None"
                    value={vectorDimension}
                    onChange={(e) => setVectorDimension(e.target.value)}
                    disabled={hasGraph}
                    aria-invalid={!!vectorDimensionError}
                    aria-describedby="vector-dimension-help"
                  />
                  <span id="vector-dimension-help" className={`block text-xs ${vectorDimensionError ? "text-red-600" : "text-gray-500"}`} aria-live="polite">
                    {vectorDimensionError ?? (hasGraph ? "Locked: this projection already has a graph. Delete the graph to change it." : "Length of the embedding:vector column. Leave blank for no vector search. Set when the graph is created.")}
                  </span>
                </label>
              </div>
            )}
          </div>
          <div>
            <Button variant="secondary" onClick={handleValidate} disabled={!!loading}><CheckCircle className="h-4 w-4" /> {loading === "validate" ? "Validating..." : "Validate Resources"}</Button>
            {renderChecks("resources")}
          </div>
        </div>
      </Card>

      {/* Queries — PGQ generator + node/edge query editors */}
      <Card>
        <div className="space-y-5">
          <p className="text-sm text-gray-600">Start a graph projection from a data lake using Athena. Define the projection with PGQ, which translates to Athena SQL, OR write Athena SQL directly. Validate the SQL queries against the selected catalog and database before executing running the projection.</p>
          {/* PGQ generator (optional, collapsible) */}
          <div className="rounded-md border border-gray-200">
            <button
              type="button"
              onClick={() => setPgqOpen((o) => !o)}
              className="flex w-full items-center gap-2 px-3 py-2 text-left text-sm font-medium text-gray-700 hover:bg-gray-50"
            >
              <ChevronRight className={`h-4 w-4 transition-transform ${pgqOpen ? "rotate-90" : ""}`} />
              Property Graph Schema (PGQ)
              <span className="font-normal text-gray-400">optional</span>
            </button>
            {pgqOpen && (
              <div className="space-y-2 border-t border-gray-200 p-3">
                <p className="text-xs text-gray-500">Define the graph with a <em>PGQ (property graph query)</em> statement beginning with <code>CREATE PROPERTY GRAPH</code>. <em>Translate and Validate SQL Queries</em> translates it into node and edge SQL queries and validates the SQL against the selected catalog and database.</p>
                <textarea
                  className="w-full rounded-md border border-gray-300 px-3 py-2 text-sm font-mono shadow-sm focus:border-blue-500 focus:ring-1 focus:ring-blue-500"
                  rows={10}
                  placeholder={"CREATE PROPERTY GRAPH g\n  VERTEX TABLES (\n    accounts AS account KEY (id) LABEL account PROPERTIES (name)\n  )\n  EDGE TABLES (\n    transfers SOURCE (src) REFERENCES account\n              DESTINATION (dst) REFERENCES account\n              LABEL transfer PROPERTIES (amount)\n  )"}
                  value={propertyGraph}
                  onChange={(e) => { setPropertyGraph(e.target.value); setTranslateValidated(false); }}
                />
                <Button variant="secondary" onClick={handleTranslate} disabled={!!loading || !propertyGraph.trim()}>
                  <Wand2 className="h-4 w-4" /> {loading === "translate" ? "Translating..." : loading === "translate-validate" ? "Validating..." : "Translate and Validate SQL Queries"}
                </Button>
                {translateValidated && (
                  <span className="ml-2 inline-flex items-center gap-1 text-sm text-green-700">
                    <CheckCircle className="h-4 w-4" /> Validated
                  </span>
                )}
                {translateError && (
                  <ErrorAlert data-testid="import-error" className="rounded-md p-3">{translateError}</ErrorAlert>
                )}
              </div>
            )}
          </div>

          <div className="rounded-md border border-gray-200">
            <button
              type="button"
              onClick={() => setNodeEdgeOpen((o) => !o)}
              className="flex w-full items-center gap-2 px-3 py-2 text-left text-sm font-medium text-gray-700 hover:bg-gray-50"
            >
              <ChevronRight className={`h-4 w-4 transition-transform ${nodeEdgeOpen ? "rotate-90" : ""}`} />
              Athena SQL (node &amp; edge queries)
            </button>
            {nodeEdgeOpen && (
              <div className="space-y-5 border-t border-gray-200 p-3">
                <p className="text-xs text-gray-500">These queries are imported as written. Validate after making changes.</p>
                {/* Node Queries */}
                <div className="space-y-3">
                  <div className="flex items-center justify-between">
                    <h2 className="text-sm font-semibold">Node Queries</h2>
                    <button onClick={addNodeQuery} className="flex items-center gap-1 text-xs text-blue-600 hover:text-blue-800">
                      <Plus className="h-3 w-3" /> Add
                    </button>
                  </div>
                  <div className="max-h-72 space-y-3 overflow-y-auto pr-1">
                    {nodeQueries.map((nq, i) => (
                      <div key={i} className={`rounded-md border overflow-hidden ${nq.failed ? "border-red-400" : "border-gray-200"}`}>
                        <div className={`flex items-center justify-between px-3 py-1.5 border-b ${nq.failed ? "bg-red-50 border-red-200" : "bg-gray-50 border-gray-200"}`}>
                          <span className={`text-xs font-medium ${nq.failed ? "text-red-700" : "text-gray-700"}`}>
                            Node {i + 1}{nq.failed && " — failed validation"}
                          </span>
                          {nodeQueries.length > 1 && (
                            <button onClick={() => removeNodeQuery(i)} className="text-gray-400 hover:text-red-600">
                              <Trash2 className="h-3 w-3" />
                            </button>
                          )}
                        </div>
                        <textarea
                          className="w-full px-3 py-2 text-sm font-mono border-0 focus:ring-0 resize-y"
                          rows={3}
                          placeholder="SELECT id AS &quot;~id&quot;, 'Label' AS &quot;~label&quot;, col1 FROM table"
                          value={nq.sql}
                          onChange={(e) => updateNodeQuery(i, e.target.value)}
                          onBlur={() => saveCurrentQueries()}
                        />
                      </div>
                    ))}
                  </div>
                </div>

                {/* Edge Queries */}
                <div className="space-y-3">
                  <div className="flex items-center justify-between">
                    <h2 className="text-sm font-semibold">Edge Queries</h2>
                    <button onClick={addEdgeQuery} className="flex items-center gap-1 text-xs text-blue-600 hover:text-blue-800">
                      <Plus className="h-3 w-3" /> Add
                    </button>
                  </div>
                  <div className="max-h-72 space-y-3 overflow-y-auto pr-1">
                    {edgeQueries.map((eq, i) => (
                      <div key={i} className={`rounded-md border overflow-hidden ${eq.failed ? "border-red-400" : "border-gray-200"}`}>
                        <div className={`flex items-center justify-between px-3 py-1.5 border-b ${eq.failed ? "bg-red-50 border-red-200" : "bg-gray-50 border-gray-200"}`}>
                          <span className={`text-xs font-medium ${eq.failed ? "text-red-700" : "text-gray-700"}`}>
                            Edge {i + 1}{eq.failed && " — failed validation"}
                          </span>
                          {edgeQueries.length > 1 && (
                            <button onClick={() => removeEdgeQuery(i)} className="text-gray-400 hover:text-red-600">
                              <Trash2 className="h-3 w-3" />
                            </button>
                          )}
                        </div>
                        <textarea
                          className="w-full px-3 py-2 text-sm font-mono border-0 focus:ring-0 resize-y"
                          rows={3}
                          placeholder="SELECT id AS &quot;~id&quot;, src AS &quot;~from&quot;, dst AS &quot;~to&quot;, 'Label' AS &quot;~label&quot; FROM table"
                          value={eq.sql}
                          onChange={(e) => updateEdgeQuery(i, { sql: e.target.value })}
                          onBlur={() => saveCurrentQueries()}
                        />
                      </div>
                    ))}
                  </div>
                </div>
                <Button variant="secondary" onClick={handleValidateQuery} disabled={!!loading}>
                  <CheckCircle className="h-4 w-4" /> {loading === "validate-query" ? "Validating..." : "Validate SQL Queries"}
                </Button>
                {renderChecks("queries")}
              </div>
            )}
          </div>
        </div>
      </Card>

      {/* Actions */}
      <div className="flex flex-col items-end gap-1">
        <div className="flex justify-end gap-2">
          <Button
            variant="secondary"
            onClick={handlePreview}
            disabled={previewBlocked !== null}
            title={previewBlocked || "Preview the first rows each query returns"}
          >
            <Eye className="h-4 w-4" /> {loading === "preview" ? "Loading..." : "Preview"}
          </Button>
          <Button
            onClick={handleExecute}
            disabled={executeBlocked !== null}
            title={executeBlocked || "Create the graph and import the query results"}
          >
            <Play className="h-4 w-4" /> Execute
          </Button>
        </div>
        {/* A disabled control that does not say why leaves the user guessing at
            three separate conditions, so name the unmet one in the page.
            `title` alone cannot do this job here: `Button` carries
            `disabled:pointer-events-none`, and a browser fires no hover on an
            element with pointer events off, so the tooltip never appears in the
            one state it exists for. `aria-live` so a screen reader hears the
            reason change without having to find the text. */}
        <div aria-live="polite" className="space-y-1">
          {executeBlocked && <p className="text-xs text-gray-500">Execute: {executeBlocked}</p>}
          {previewBlocked && previewBlocked !== executeBlocked && (
            <p className="text-xs text-gray-500">Preview: {previewBlocked}</p>
          )}
        </div>
      </div>

      {/* Preview */}
      {preview && (
        <div className="space-y-4">
          {preview.map((result, i) => {
            const activeNodeCount = nodeQueries.filter(q => q.sql.trim()).length;
            const isNode = i < activeNodeCount;
            return (
              <Card key={i}>
                <h2 className="mb-2 text-sm font-medium">{isNode ? `Node ${i + 1}` : `Edge ${i - activeNodeCount + 1}`} Preview</h2>
                <div className="overflow-auto">
                  <Table>
                    <TableHeader>
                      <TableRow>{result.columns.map((col) => <TableHead key={col} className="px-3 py-2">{col}</TableHead>)}</TableRow>
                    </TableHeader>
                    <TableBody>
                      {result.rows.map((row, ri) => (
                        <TableRow key={ri}>
                          {/* One line per cell: a long value (a description, an embedding) would otherwise make its row very tall. The full value shows on hover. */}
                          {row.map((cell, ci) => <TableCell key={ci} title={cell} className="max-w-xs overflow-hidden px-3 py-2 text-ellipsis whitespace-nowrap">{cell}</TableCell>)}
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                </div>
              </Card>
            );
          })}
        </div>
      )}

      {/* Progress */}
      {status && (
        <Card>
          {status.status === "complete" ? (
            <div className="space-y-2">
              <p className="text-sm font-medium text-green-700">✓ Graph ready</p>
              {status.graph_endpoint && <p className="text-sm text-gray-600">Endpoint: <code className="rounded bg-gray-100 px-1">{status.graph_endpoint}</code></p>}
            </div>
          ) : (
            <div className="space-y-2">
              <ProgressBar value={status.progress} label={status.step_label || status.step || "Running..."} />
            </div>
          )}
        </Card>
      )}

      {/* Error */}
      {error && (
        <ErrorAlert data-testid="import-error" className="rounded-md p-4">{error}</ErrorAlert>
      )}
    </div>
  );
}
