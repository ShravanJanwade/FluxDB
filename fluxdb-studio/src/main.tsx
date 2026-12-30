import React, { lazy, Suspense, useLayoutEffect } from "react";
import ReactDOM from "react-dom/client";
import {
  BrowserRouter,
  Navigate,
  Route,
  Routes,
  useLocation,
  useNavigationType,
} from "react-router-dom";
import AuthScreen from "./auth/AuthScreen";
import Landing from "./marketing/Landing";
import { DirectProvider } from "./lib/direct";
import { SessionProvider, useSession } from "./lib/session";
import { applyStoredThemeEarly, ThemeProvider } from "./lib/theme";
import { ToastProvider } from "./lib/toast";
import "./styles/tokens.css";

// The console and the documentation are loaded on demand. A first-time visitor
// lands on the marketing page, and there is no reason for them to download the
// charting library or the workspace screens to read it.
const Shell = lazy(() => import("./app/Shell"));
const Docs = lazy(() => import("./app/Docs"));
const Overview = lazy(() => import("./app/Overview"));
const Buckets = lazy(() => import("./app/Buckets"));
const Explorer = lazy(() => import("./app/Explorer"));
const QueryWorkspace = lazy(() => import("./app/QueryWorkspace"));
const Dashboards = lazy(() => import("./app/Dashboards"));
const Monitors = lazy(() => import("./app/Monitors"));
const Agent = lazy(() => import("./app/Agent"));
const ApiKeys = lazy(() => import("./app/ApiKeys"));
const Connections = lazy(() => import("./app/Connections"));
const Health = lazy(() => import("./app/Health"));
const Members = lazy(() => import("./app/Members"));
const Activity = lazy(() => import("./app/Activity"));
const ProjectSettings = lazy(() =>
  import("./app/Settings").then((module) => ({
    default: module.ProjectSettings,
  })),
);
const AccountSettings = lazy(() =>
  import("./app/Settings").then((module) => ({
    default: module.AccountSettings,
  })),
);

/** Shown while a lazily loaded screen is in flight. */
function Loading({ label }: { label: string }) {
  return (
    <div className="shell-loading">
      <div className="loading" role="status">
        <span className="spinner" aria-hidden />
        <span>{label}</span>
      </div>
    </div>
  );
}

/**
 * A fallback that stays invisible for a moment before appearing.
 *
 * Each screen is a separate chunk, so the first visit to one suspends while it
 * downloads. On a fast connection that is a few dozen milliseconds — long
 * enough for a spinner to appear and vanish, which reads as jank rather than as
 * progress. Showing nothing until the wait is long enough to be worth reporting
 * removes the flicker without hiding a genuinely slow load.
 */
function DeferredLoading({
  label,
  delay = 250,
}: {
  label: string;
  delay?: number;
}) {
  const [visible, setVisible] = React.useState(false);
  React.useEffect(() => {
    const timer = window.setTimeout(() => setVisible(true), delay);
    return () => window.clearTimeout(timer);
  }, [delay]);
  return visible ? <Loading label={label} /> : null;
}

// Applied before the first paint so a dark-theme visitor never sees a white
// flash on a cold load.
applyStoredThemeEarly();

/** Requires a session, and remembers where the visitor was going. */
function RequireSession({ children }: { children: React.ReactNode }) {
  const { status } = useSession();
  const location = useLocation();
  if (status === "loading") {
    return <Loading label="Checking your session…" />;
  }
  if (status === "anonymous") {
    return (
      <Navigate
        to={`/login?next=${encodeURIComponent(location.pathname + location.search)}`}
        replace
      />
    );
  }
  return <>{children}</>;
}

/** `/app` has no project in it; send the visitor to one they can open. */
function AppEntry() {
  const { status, defaultProjectId } = useSession();
  if (status === "loading") {
    return <Loading label="Opening your workspace…" />;
  }
  if (!defaultProjectId) {
    return (
      <div className="shell-loading">
        <div className="card shell-error">
          <h2>No projects yet</h2>
          <p>
            Your account has no project to open. This is unusual — signing up
            creates one. Try signing out and in again, or start the demo.
          </p>
          <div className="shell-error-actions">
            <a className="btn" href="/login?demo=1">
              Open the demo
            </a>
            <a className="btn btn-primary" href="/login">
              Sign in again
            </a>
          </div>
        </div>
      </div>
    );
  }
  return <Navigate to={`/app/p/${defaultProjectId}`} replace />;
}

function NotFound() {
  return (
    <div className="shell-loading">
      <div className="card shell-error">
        <h2>That page does not exist</h2>
        <p>
          The link may be out of date, or the project may have been deleted.
        </p>
        <div className="shell-error-actions">
          <a className="btn" href="/">
            Go to the front page
          </a>
          <a className="btn btn-primary" href="/app">
            Open the console
          </a>
        </div>
      </div>
    </div>
  );
}

/**
 * Where a page opens. A link opens its page at the top: the router keeps the
 * old scroll position, so a link in the front page's footer used to open the
 * docs at their end. A shared link to a section, such as /#engine, arrives
 * before that section is drawn, so the first page goes to it once it is. A
 * reload, Back and Forward are left alone: the browser restores where they were.
 */
function ScrollOnArrival() {
  const { pathname } = useLocation();
  const arrival = useNavigationType();
  useLayoutEffect(() => {
    const [visit] = performance.getEntriesByType(
      "navigation",
    ) as PerformanceNavigationTiming[];
    const section = window.location.hash.slice(1);
    if (section && visit?.type === "navigate")
      document.getElementById(section)?.scrollIntoView();
  }, []);
  useLayoutEffect(() => {
    if (arrival !== "POP") window.scrollTo(0, 0);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [pathname]);
  return null;
}

function App() {
  return (
    <BrowserRouter>
      <ScrollOnArrival />
      <ThemeProvider>
        <ToastProvider>
          <SessionProvider>
            <DirectProvider>
              <Suspense fallback={<DeferredLoading label="Loading…" />}>
                <Routes>
                  <Route path="/" element={<Landing />} />
                  <Route path="/login" element={<AuthScreen mode="signin" />} />
                  <Route
                    path="/signup"
                    element={<AuthScreen mode="signup" />}
                  />
                  <Route path="/docs" element={<Docs />} />
                  <Route
                    path="/app"
                    element={
                      <RequireSession>
                        <AppEntry />
                      </RequireSession>
                    }
                  />
                  <Route
                    path="/app/p/:projectId"
                    element={
                      <RequireSession>
                        <Shell />
                      </RequireSession>
                    }
                  >
                    <Route index element={<Overview />} />
                    <Route path="buckets" element={<Buckets />} />
                    <Route path="explorer" element={<Explorer />} />
                    <Route path="query" element={<QueryWorkspace />} />
                    <Route path="dashboards" element={<Dashboards />} />
                    <Route path="monitors" element={<Monitors />} />
                    <Route path="agent" element={<Agent />} />
                    <Route path="keys" element={<ApiKeys />} />
                    <Route path="connections" element={<Connections />} />
                    <Route path="health" element={<Health />} />
                    <Route path="members" element={<Members />} />
                    <Route path="activity" element={<Activity />} />
                    <Route path="settings" element={<ProjectSettings />} />
                    <Route path="account" element={<AccountSettings />} />
                  </Route>
                  <Route path="*" element={<NotFound />} />
                </Routes>
              </Suspense>
            </DirectProvider>
          </SessionProvider>
        </ToastProvider>
      </ThemeProvider>
    </BrowserRouter>
  );
}

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
