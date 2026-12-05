/**
 * The front page's navigation: two panels (Product, Developers), two plain
 * links, and the actions. A panel opens on click, or on hover after a short
 * pause so a pointer passing over the bar does not flash it open, and closes
 * on Escape, on a click elsewhere and when focus leaves it. Moving from one
 * open panel to the other swaps at once rather than replaying the entrance.
 * On a phone the whole menu is one full-screen sheet.
 */

import { useEffect, useRef, useState } from "react";
import { Link, useLocation } from "react-router-dom";
import { ArrowUpRight, ChevronDown, Github, Menu, X } from "lucide-react";
import { Logo } from "../components/Logo";

export const REPOSITORY = "https://github.com/ShravanJanwade/FluxDB";

type Item = { label: string; detail: string; href: string; external?: boolean };
type Panel = {
  id: "product" | "developers";
  label: string;
  groups: { title: string; items: Item[] }[];
  feature?: { title: string; detail: string; href: string; action: string };
};

const PANELS: Panel[] = [
  {
    id: "product",
    label: "Product",
    groups: [
      {
        title: "Storage engine",
        items: [
          {
            label: "Write-ahead log",
            detail: "Logged before it is acknowledged",
            href: "#engine",
          },
          {
            label: "Compressed SSTables",
            detail: "Typed, LZ4, bloom filters",
            href: "#engine",
          },
          {
            label: "SQL over time",
            detail: "GROUP BY time, with tags",
            href: "#engine",
          },
        ],
      },
      {
        title: "Console",
        items: [
          {
            label: "Dashboards",
            detail: "Panels over live queries",
            href: "#console",
          },
          {
            label: "Monitors and alerts",
            detail: "Threshold checks each minute",
            href: "#console",
          },
          {
            label: "API keys and roles",
            detail: "Scoped, hashed, revocable",
            href: "#console",
          },
        ],
      },
    ],
    feature: {
      title: "Live demo",
      detail: "A seeded fleet with an incident already in it. No email needed.",
      href: "/login?demo=1",
      action: "Try the live demo",
    },
  },
  {
    id: "developers",
    label: "Developers",
    groups: [
      {
        title: "Start",
        items: [
          {
            label: "Quickstart",
            detail: "A first point in one request",
            href: "#quickstart",
          },
          {
            label: "Documentation",
            detail: "Data model, SQL and the API",
            href: "/docs",
          },
          {
            label: "OpenAPI document",
            detail: "Every endpoint, as JSON",
            href: "/api/v1/openapi.json",
          },
        ],
      },
      {
        title: "Source",
        items: [
          {
            label: "GitHub repository",
            detail: "Engine, console and SDK",
            href: REPOSITORY,
            external: true,
          },
          {
            label: "Architecture notes",
            detail: "How each layer is tested",
            href: `${REPOSITORY}/blob/master/docs/ARCHITECTURE.md`,
            external: true,
          },
          {
            label: "Use-case apps",
            detail: "Three apps on the public API",
            href: "#use-cases",
          },
        ],
      },
    ],
  },
];

function ItemLink({ item, onPick }: { item: Item; onPick: () => void }) {
  const body = (
    <>
      <strong>
        {item.label}
        {item.external && <ArrowUpRight size={12} aria-hidden />}
      </strong>
      <span>{item.detail}</span>
    </>
  );
  if (item.href.startsWith("/") && !item.href.startsWith("/api")) {
    return (
      <Link className="m-mega-item" to={item.href} onClick={onPick}>
        {body}
      </Link>
    );
  }
  return (
    <a
      className="m-mega-item"
      href={item.href}
      onClick={onPick}
      {...(item.external
        ? { target: "_blank", rel: "noreferrer noopener" }
        : undefined)}
    >
      {body}
    </a>
  );
}

export function MegaNav() {
  const [open, setOpen] = useState<Panel["id"] | null>(null);
  const [swapping, setSwapping] = useState(false);
  const [sheet, setSheet] = useState(false);
  const [scrolled, setScrolled] = useState(false);
  const bar = useRef<HTMLElement>(null);
  const hover = useRef(0);
  const location = useLocation();

  useEffect(() => {
    const onScroll = () => setScrolled(window.scrollY > 8);
    onScroll();
    window.addEventListener("scroll", onScroll, { passive: true });
    return () => window.removeEventListener("scroll", onScroll);
  }, []);

  useEffect(() => {
    setOpen(null);
    setSheet(false);
  }, [location.pathname, location.hash]);

  useEffect(() => {
    if (!open && !sheet) return;
    const onKey = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setOpen(null);
        setSheet(false);
      }
    };
    const onDown = (event: MouseEvent) => {
      if (!bar.current?.contains(event.target as Node)) setOpen(null);
    };
    document.addEventListener("keydown", onKey);
    document.addEventListener("mousedown", onDown);
    return () => {
      document.removeEventListener("keydown", onKey);
      document.removeEventListener("mousedown", onDown);
    };
  }, [open, sheet]);

  useEffect(() => {
    document.body.style.overflow = sheet ? "hidden" : "";
    return () => {
      document.body.style.overflow = "";
    };
  }, [sheet]);

  const show = (id: Panel["id"] | null) => {
    setSwapping(open !== null && id !== null && id !== open);
    setOpen(id);
  };
  const hoverOpen = (id: Panel["id"]) => {
    window.clearTimeout(hover.current);
    hover.current = window.setTimeout(() => show(id), open ? 0 : 120);
  };
  const hoverLeave = () => {
    window.clearTimeout(hover.current);
    hover.current = window.setTimeout(() => show(null), 160);
  };
  const close = () => {
    setOpen(null);
    setSheet(false);
  };

  return (
    <header
      ref={bar}
      className={`m-nav${scrolled ? " is-scrolled" : ""}${
        open ? " is-open" : ""
      }`}
      onBlur={(event) => {
        if (!event.currentTarget.contains(event.relatedTarget as Node)) {
          setOpen(null);
        }
      }}
    >
      <div className="m-shell m-nav-inner">
        <Link to="/" className="m-nav-brand" aria-label="FluxDB home">
          <Logo size={24} />
        </Link>

        <nav className="m-nav-menu" aria-label="Main">
          <ul>
            {PANELS.map((panel) => (
              <li
                key={panel.id}
                onPointerEnter={(event) => {
                  if (event.pointerType === "mouse") hoverOpen(panel.id);
                }}
                onPointerLeave={(event) => {
                  if (event.pointerType === "mouse") hoverLeave();
                }}
              >
                <button
                  type="button"
                  className="m-nav-trigger"
                  aria-expanded={open === panel.id}
                  aria-controls={`m-mega-${panel.id}`}
                  onClick={() => show(open === panel.id ? null : panel.id)}
                >
                  {panel.label}
                  <ChevronDown size={14} strokeWidth={1.75} aria-hidden />
                </button>
                <div
                  id={`m-mega-${panel.id}`}
                  className={`m-mega${swapping ? " is-swapping" : ""}`}
                  hidden={open !== panel.id}
                >
                  <div className="m-mega-groups">
                    {panel.groups.map((group) => (
                      <div key={group.title} className="m-mega-group">
                        <p className="m-mega-title">{group.title}</p>
                        {group.items.map((item) => (
                          <ItemLink
                            key={item.label}
                            item={item}
                            onPick={close}
                          />
                        ))}
                      </div>
                    ))}
                  </div>
                  {panel.feature && (
                    <Link
                      className="m-mega-feature"
                      to={panel.feature.href}
                      onClick={close}
                    >
                      <strong>{panel.feature.title}</strong>
                      <span>{panel.feature.detail}</span>
                      <em>{panel.feature.action}</em>
                    </Link>
                  )}
                </div>
              </li>
            ))}
            <li>
              <a className="m-nav-link" href="#use-cases">
                Use cases
              </a>
            </li>
            <li>
              <Link className="m-nav-link" to="/docs">
                Docs
              </Link>
            </li>
          </ul>
        </nav>

        <div className="m-nav-actions">
          <a
            className="m-nav-icon"
            href={REPOSITORY}
            target="_blank"
            rel="noreferrer noopener"
            aria-label="Source on GitHub"
          >
            <Github size={17} strokeWidth={1.75} aria-hidden />
          </a>
          <Link className="m-nav-link m-nav-signin" to="/login">
            Sign in
          </Link>
          <Link className="m-pill m-pill-sm" to="/login?demo=1">
            Try the live demo
          </Link>
          <button
            type="button"
            className="m-nav-burger"
            aria-expanded={sheet}
            aria-controls="m-sheet"
            aria-label={sheet ? "Close the menu" : "Open the menu"}
            onClick={() => setSheet((now) => !now)}
          >
            {sheet ? (
              <X size={20} strokeWidth={1.75} aria-hidden />
            ) : (
              <Menu size={20} strokeWidth={1.75} aria-hidden />
            )}
          </button>
        </div>
      </div>

      {sheet && (
        <div id="m-sheet" className="m-sheet">
          <div className="m-shell">
            {PANELS.map((panel) => (
              <div key={panel.id} className="m-sheet-group">
                <p className="m-mega-title">{panel.label}</p>
                {panel.groups
                  .flatMap((group) => group.items)
                  .map((item) => (
                    <ItemLink key={item.label} item={item} onPick={close} />
                  ))}
              </div>
            ))}
            <div className="m-sheet-actions">
              <Link className="m-pill m-pill-lg" to="/login?demo=1">
                Try the live demo
              </Link>
              <Link className="m-pill m-pill-lg m-pill-quiet" to="/login">
                Sign in
              </Link>
            </div>
          </div>
        </div>
      )}
    </header>
  );
}
