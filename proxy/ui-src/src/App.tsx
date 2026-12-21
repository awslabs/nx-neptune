import { useState, useMemo, useSyncExternalStore } from "react";
import { Routes, Route, Navigate, useNavigate } from "react-router";
import { AlertTriangle } from "lucide-react";
import { Sidebar } from "./components/Sidebar";
import { Import } from "./pages/Import";
import { Projections } from "./pages/Projections";
import { Graphs } from "./pages/Graphs";
import { Projects } from "./pages/Projects";
import { Landing } from "./pages/Landing";
import { useKeyboard } from "./hooks/useKeyboard";
import { tokenStatus, TOKEN_EXPIRED_MESSAGE } from "./api";
import { ErrorAlert } from "./components/ui";
import { ConfirmProvider } from "./components/confirm";

export default function App() {
  const [collapsed, setCollapsed] = useState(false);
  const navigate = useNavigate();

  const handlers = useMemo(() => ({
    "[": () => setCollapsed(c => !c),
    "r": () => navigate(0),
  }), [navigate]);

  useKeyboard(handlers);

  const tokenExpired = useSyncExternalStore(tokenStatus.subscribe, tokenStatus.isExpired);

  return (
    <ConfirmProvider>
      <div className="flex h-screen">
        <Sidebar collapsed={collapsed} onToggle={() => setCollapsed(c => !c)} />
        <main className="flex-1 overflow-auto p-6">
          {tokenExpired && (
            <ErrorAlert className="mb-4 gap-x-3 p-3">
              <AlertTriangle aria-hidden="true" />
              <p>{TOKEN_EXPIRED_MESSAGE}</p>
            </ErrorAlert>
          )}
          <Routes>
            <Route path="/" element={<Landing />} />
            <Route path="/import" element={<Import />} />
            <Route path="/projections" element={<Projections />} />
            <Route path="/graphs" element={<Graphs />} />
            <Route path="/projects" element={<Projects />} />
          </Routes>
        </main>
      </div>
    </ConfirmProvider>
  );
}
