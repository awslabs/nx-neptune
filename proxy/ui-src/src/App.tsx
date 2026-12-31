import { useCallback, useState, useMemo, useSyncExternalStore } from "react";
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

// The cookie shadcn's SidebarProvider writes (ui/sidebar.tsx, SIDEBAR_COOKIE_NAME).
// Reading it back keeps the panel open or collapsed across reloads.
const SIDEBAR_COOKIE = "sidebar_state";
const SIDEBAR_COOKIE_MAX_AGE = 60 * 60 * 24 * 7;

function readSidebarOpen(): boolean {
  const match = document.cookie.match(new RegExp(`(?:^|; )${SIDEBAR_COOKIE}=(true|false)`));
  return match ? match[1] === "true" : true;
}

export default function App() {
  // The sidebar's open state lives here so the `[` shortcut can drive it.
  // shadcn's own Ctrl/Cmd+B shortcut works too.
  const [open, setOpenState] = useState(readSidebarOpen);
  // Every path writes the cookie: the provider only writes it for its own
  // button and shortcut, not for `[`.
  const setOpen = useCallback((next: boolean | ((o: boolean) => boolean)) => {
    setOpenState((prev) => {
      const value = typeof next === "function" ? next(prev) : next;
      document.cookie = `${SIDEBAR_COOKIE}=${value}; path=/; max-age=${SIDEBAR_COOKIE_MAX_AGE}; SameSite=Lax`;
      return value;
    });
  }, []);
  const navigate = useNavigate();

  const handlers = useMemo(() => ({
    "[": () => setOpen(o => !o),
    "r": () => navigate(0),
  }), [navigate, setOpen]);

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
