import { useEffect, useState, useRef } from "react";
import { NavLink, useLocation, useNavigate } from "react-router";
import { Network, PanelLeftClose, PanelLeftOpen, ChevronDown, ChevronRight, Circle, Plus, Trash2, Upload } from "lucide-react";
import { clsx } from "clsx";
import { projectApi, projection, type Project, type Projection } from "../api";
import { useConfirm } from "./confirm";
import { IconButton } from "./ui";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import {
  Sidebar,
  SidebarContent,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuAction,
  SidebarMenuBadge,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarMenuSub,
  SidebarMenuSubButton,
  SidebarMenuSubItem,
  useSidebar,
} from "@/components/ui/sidebar";

// "!" because the sub-menu button recolors its icons; the dot must keep its status color.
const statusColor: Record<string, string> = {
  complete: "text-green-500!",
  executing: "text-blue-500!",
  importing: "text-blue-500!",
  failed: "text-red-500!",
};

// The active link is tinted with the sidebar's primary color (the UI's blue)
// rather than shadcn's default gray accent. Hover keeps the gray accent.
const ACTIVE = "data-active:bg-sidebar-primary/10 data-active:text-sidebar-primary";

// Small icon buttons in the "Projects" heading row.
const HEADING_ACTION =
  "rounded p-0.5 text-sidebar-foreground/50 hover:text-sidebar-foreground focus-visible:ring-2 focus-visible:ring-sidebar-ring outline-hidden";

export function AppSidebar() {
  const [projects, setProjects] = useState<Project[]>([]);
  const [projections, setProjections] = useState<Projection[]>([]);
  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const fileInputRef = useRef<HTMLInputElement>(null);
  const location = useLocation();
  const navigate = useNavigate();
  const confirm = useConfirm();
  const { open, toggleSidebar } = useSidebar();

  // Auto-expand the active project from URL
  useEffect(() => {
    const params = new URLSearchParams(location.search);
    const activeProject = params.get("project");
    const projectionId = params.get("projection");
    let projectToExpand = activeProject;
    if (!projectToExpand && projectionId) {
      const match = projections.find(p => p.id === projectionId);
      if (match?.project_id) projectToExpand = match.project_id;
    }
    if (projectToExpand) {
      setExpanded(prev => {
        if (prev.has(projectToExpand)) return prev;
        const next = new Set(prev);
        next.add(projectToExpand);
        return next;
      });
    }
  }, [location.search, projections]);

  useEffect(() => {
    loadProjects();
    const handler = () => loadProjects();
    window.addEventListener("projects-changed", handler);
    return () => window.removeEventListener("projects-changed", handler);
  }, []);

  function loadProjects() {
    projectApi.list().then(setProjects);
    projection.list().then(setProjections);
  }

  function setOpenProject(id: string, isOpen: boolean) {
    setExpanded(prev => {
      const next = new Set(prev);
      if (isOpen) next.add(id);
      else next.delete(id);
      return next;
    });
  }

  const projByProject = (projectId: string) => projections.filter(p => p.project_id === projectId);

  async function handleImportFile(e: React.ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0];
    if (!file) return;
    try {
      const text = await file.text();
      const data = JSON.parse(text);
      const result = await projectApi.importProject(data);
      loadProjects();
      window.dispatchEvent(new Event("projects-changed"));
      navigate(`/projections?project=${result.imported.id}`);
    } catch {
      // silently fail — Projects page has better error display
    }
    e.target.value = "";
  }

  async function deleteProject(proj: Project) {
    if (!(await confirm({ title: `Delete project "${proj.name}" and all its graphs?`, description: "This cannot be undone.", confirmLabel: "Delete", destructive: true }))) return;
    await projectApi.delete(proj.id);
    loadProjects();
    if (location.search.includes(proj.id)) navigate("/");
  }

  return (
    <Sidebar collapsible="icon">
      <SidebarHeader className="h-14 flex-row items-center justify-between border-b border-sidebar-border px-3 group-data-[collapsible=icon]:justify-center group-data-[collapsible=icon]:px-2">
        <NavLink to="/" className="flex items-center gap-2 hover:opacity-80 group-data-[collapsible=icon]:hidden">
          <Network className="h-5 w-5 text-sidebar-primary" />
          <span className="text-sm font-semibold">nx-neptune</span>
        </NavLink>
        <IconButton
          onClick={toggleSidebar}
          className="size-6 text-sidebar-foreground/70 aria-expanded:bg-transparent hover:bg-sidebar-accent hover:text-sidebar-accent-foreground"
          aria-label={open ? "Collapse sidebar" : "Expand sidebar"}
          aria-expanded={open}
          title={open ? "Collapse sidebar" : "Expand sidebar"}
        >
          {open ? <PanelLeftClose /> : <PanelLeftOpen />}
        </IconButton>
      </SidebarHeader>

      <SidebarContent>
        <SidebarGroup>
          <SidebarMenu>
            <SidebarMenuItem>
              <SidebarMenuButton asChild isActive={location.pathname.startsWith("/graphs")} tooltip="Graphs" className={ACTIVE}>
                <NavLink to="/graphs">
                  <Network />
                  <span>Graphs</span>
                </NavLink>
              </SidebarMenuButton>
            </SidebarMenuItem>
          </SidebarMenu>
        </SidebarGroup>

        {/* The project tree has no icon-only form, so it hides while collapsed (as before). */}
        <SidebarGroup className="group-data-[collapsible=icon]:hidden">
          <SidebarGroupLabel className="justify-between">
            <span className="uppercase">Projects</span>
            <span className="flex items-center gap-1">
              <DropdownMenu>
                <DropdownMenuTrigger className={HEADING_ACTION} title="Import Project">
                  <Upload className="h-3 w-3" />
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  <DropdownMenuItem onSelect={() => fileInputRef.current?.click()}>Upload file</DropdownMenuItem>
                </DropdownMenuContent>
              </DropdownMenu>
              <NavLink to="/projects" className={HEADING_ACTION} title="Add Project">
                <Plus className="h-3 w-3" />
              </NavLink>
            </span>
            <input
              ref={fileInputRef}
              type="file"
              accept=".json,application/json"
              className="hidden"
              onChange={handleImportFile}
              aria-label="Import project file"
            />
          </SidebarGroupLabel>
          <SidebarGroupContent>
            <SidebarMenu>
              {projects.map(proj => {
                const projs = projByProject(proj.id);
                const isOpen = expanded.has(proj.id);
                const isDeleting = proj.status === "deleting";
                return (
                  <Collapsible
                    key={proj.id}
                    asChild
                    open={isOpen && !isDeleting}
                    onOpenChange={(o) => setOpenProject(proj.id, o)}
                    disabled={isDeleting}
                  >
                    <SidebarMenuItem>
                      {/* The project row on its own (not the sub-list under it), so
                          hovering a graph row does not show this project's trash. */}
                      <div className="group/row relative">
                        <CollapsibleTrigger
                          className="absolute top-1.5 left-1 z-10 rounded p-1 text-sidebar-foreground/70 hover:text-sidebar-foreground disabled:opacity-50"
                          aria-label={isOpen ? `Collapse ${proj.name}` : `Expand ${proj.name}`}
                        >
                          {isOpen ? <ChevronDown className="h-3 w-3" /> : <ChevronRight className="h-3 w-3" />}
                        </CollapsibleTrigger>
                        {isDeleting ? (
                          <SidebarMenuButton disabled className="pl-7 italic">
                            <span>{proj.name} (deleting...)</span>
                          </SidebarMenuButton>
                        ) : (
                          <SidebarMenuButton asChild className="pl-7 font-medium">
                            <NavLink to={`/projections?project=${proj.id}`}>
                              <span>{proj.name}</span>
                            </NavLink>
                          </SidebarMenuButton>
                        )}
                        {!isDeleting && (
                          // Shown on hover or focus of the row. Below md (touch) it always
                          // shows, so the count hides there instead of drawing under it.
                          <SidebarMenuAction
                            onClick={() => deleteProject(proj)}
                            title="Delete project"
                            aria-label={`Delete project ${proj.name}`}
                            className="hover:text-red-600 md:opacity-0 md:group-hover/row:opacity-100 md:group-focus-within/row:opacity-100"
                          >
                            <Trash2 className="h-3 w-3" />
                          </SidebarMenuAction>
                        )}
                        {!isDeleting && projs.length > 0 && (
                          <SidebarMenuBadge className="max-md:hidden group-hover/row:hidden group-focus-within/row:hidden">{projs.length}</SidebarMenuBadge>
                        )}
                      </div>
                      <CollapsibleContent>
                        <SidebarMenuSub>
                          {projs.map(p => (
                            <SidebarMenuSubItem key={p.id}>
                              <SidebarMenuSubButton asChild size="sm">
                                <NavLink to={`/import?projection=${p.id}`}>
                                  <Circle className={clsx("h-2! w-2! fill-current", statusColor[p.status] || "text-gray-400!")} />
                                  <span>{p.graph_name || p.id.slice(0, 8)}</span>
                                </NavLink>
                              </SidebarMenuSubButton>
                            </SidebarMenuSubItem>
                          ))}
                          <SidebarMenuSubItem>
                            <SidebarMenuSubButton asChild size="sm" className="text-sidebar-foreground/70">
                              <NavLink to={`/import?project=${proj.id}&t=${Date.now()}`}>
                                <span>+ Add Graph</span>
                              </NavLink>
                            </SidebarMenuSubButton>
                          </SidebarMenuSubItem>
                        </SidebarMenuSub>
                      </CollapsibleContent>
                    </SidebarMenuItem>
                  </Collapsible>
                );
              })}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>
    </Sidebar>
  );
}
