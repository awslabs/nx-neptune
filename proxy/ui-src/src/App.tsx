import { useState, useMemo, useSyncExternalStore } from "react";
import { Routes, Route, Navigate, useNavigate } from "react-router";
import { AlertTriangle } from "lucide-react";
import { AppSidebar } from "./components/Sidebar";
import { Import } from "./pages/Import";
import { Projections } from "./pages/Projections";
import { Graphs } from "./pages/Graphs";
import { Projects } from "./pages/Projects";
import { Landing } from "./pages/Landing";
import { useKeyboard } from "./hooks/useKeyboard";
import { tokenStatus, TOKEN_EXPIRED_MESSAGE } from "./api";
import { ErrorAlert } from "./components/ui";
import { ConfirmProvider } from "./components/confirm";
import { SidebarInset, SidebarProvider, SidebarTrigger } from "@/components/ui/sidebar";
import { TooltipProvider } from "@/components/ui/tooltip";

export default function App() {
  // The sidebar's open state lives here so the `[` shortcut can drive it.
  // shadcn's own Ctrl/Cmd+B shortcut works too.
  const [open, setOpen] = useState(true);
  const navigate = useNavigate();

  const handlers = useMemo(() => ({
    "[": () => setOpen(o => !o),
    "r": () => navigate(0),
  }), [navigate]);

  useKeyboard(handlers);

  const tokenExpired = useSyncExternalStore(tokenStatus.subscribe, tokenStatus.isExpired);

  return (
    <ConfirmProvider>
      <TooltipProvider>
        <SidebarProvider open={open} onOpenChange={setOpen} className="h-screen">
          <AppSidebar />
          {/* bg-gray-50: the page color it had before; SidebarInset paints bg-background (white). */}
          <SidebarInset className="overflow-auto bg-gray-50 p-6">
            {/* On a narrow screen the sidebar is a slide-out, so it needs a button on the page. */}
            <SidebarTrigger className="mb-2 md:hidden" />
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
          </SidebarInset>
        </SidebarProvider>
      </TooltipProvider>
    </ConfirmProvider>
  );
}
