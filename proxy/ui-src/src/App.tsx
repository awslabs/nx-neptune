import { useState, useMemo, useSyncExternalStore } from "react";
import { Routes, Route, Navigate, useNavigate } from "react-router";
import { AlertTriangle } from "lucide-react";
import { Sidebar } from "./components/Sidebar";
import { Import } from "./pages/Import";
import { Details } from "./pages/Details";
import { Projections } from "./pages/Projections";
import { Graphs } from "./pages/Graphs";
import { Projects } from "./pages/Projects";
import { Landing } from "./pages/Landing";
import { AssistantProvider, useAssistant } from "./assistant/context";
import { AssistantDrawer, AssistantLauncher } from "./assistant/AssistantDrawer";
import { useKeyboard } from "./hooks/useKeyboard";
import { ResizableHandle, ResizablePanel, ResizablePanelGroup } from "@/components/ui/resizable";
import { tokenStatus, TOKEN_EXPIRED_MESSAGE } from "./api";

export default function App() {
  return (
    <AssistantProvider>
      <AppShell />
    </AssistantProvider>
  );
}

// The page and the assistant share the width: opening the assistant shrinks the
// page instead of covering it, and the handle between them resizes both.
function AppShell() {
  const [collapsed, setCollapsed] = useState(false);
  const navigate = useNavigate();
  const { open } = useAssistant();

  const handlers = useMemo(() => ({
    "[": () => setCollapsed(c => !c),
    "r": () => navigate(0),
  }), [navigate]);

  useKeyboard(handlers);

  const tokenExpired = useSyncExternalStore(tokenStatus.subscribe, tokenStatus.isExpired);

  return (
    <div className="flex h-screen">
      <Sidebar collapsed={collapsed} onToggle={() => setCollapsed(c => !c)} />
      <ResizablePanelGroup orientation="horizontal" className="min-w-0 flex-1">
        <ResizablePanel id="page" minSize={400}>
          <main className="h-full overflow-auto p-6">
            {tokenExpired && (
              <div role="alert" className="mb-4 flex items-start gap-3 rounded-lg border border-red-200 bg-red-50 p-3">
                <AlertTriangle aria-hidden="true" className="mt-0.5 h-4 w-4 flex-shrink-0 text-red-600" />
                <p className="text-sm text-red-700">{TOKEN_EXPIRED_MESSAGE}</p>
              </div>
            )}
            <Routes>
              <Route path="/" element={<Landing />} />
              <Route path="/import" element={<Import />} />
              <Route path="/details" element={<Details />} />
              <Route path="/projections" element={<Projections />} />
              <Route path="/graphs" element={<Graphs />} />
              <Route path="/projects" element={<Projects />} />
            </Routes>
          </main>
        </ResizablePanel>
        {open && (
          <>
            <ResizableHandle withHandle />
            <ResizablePanel
              id="assistant"
              defaultSize={380}
              minSize={320}
              maxSize="60"
              groupResizeBehavior="preserve-pixel-size"
            >
              <AssistantDrawer />
            </ResizablePanel>
          </>
        )}
      </ResizablePanelGroup>
      <AssistantLauncher />
    </div>
  );
}
