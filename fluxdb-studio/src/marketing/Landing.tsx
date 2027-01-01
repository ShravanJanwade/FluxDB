/**
 * The public front page.
 *
 * Built from the taste kit's deal for a developer tool: the triptych hero,
 * the green-black-and-bone palette, pill buttons, a mega-menu bar, sections
 * separated by space, a pinned three-step section and a closing word. Every
 * number on it is measured from the running instance or comes from the
 * repository, and the limits are stated as plainly as the features.
 */

import { useEffect, useRef, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";
import { ArrowRight, ArrowUpRight, Check, Copy, Play } from "lucide-react";
import { Logo } from "../components/Logo";
import { ThemeToggle } from "../components/ThemeToggle";
import { api } from "../lib/api";
import { count, decimal, uptime } from "../lib/format";
import type { PublicStats } from "../lib/types";
import { CHECKOUT, HeroCollage, MiniChart, PAYMENTS, SEARCH } from "./collage";
import { Film, INTRO_LENGTH, type FilmHandle } from "./film";
import { LiquidType, PinnedChapters, type Chapter } from "./moments";
import { MegaNav, REPOSITORY } from "./nav";
import "../styles/marketing.css";

const USE_CASES_URL = "https://fluxdb-use-cases.vercel.app";

export default function Landing() {
  const [stats, setStats] = useState<PublicStats | null>(null);
  const film = useRef<FilmHandle>(null);

  useEffect(() => {
    // The hero quotes this instance's own figures. If the call fails they
    // are left out rather than replaced with placeholders.
    api
      .publicStats()
      .then(setStats)
      .catch(() => setStats(null));
    document.title = "FluxDB: a time-series database you can read end to end";
  }, []);

  return (
    <div className="marketing">
      <MegaNav />
      <main>
        <Hero stats={stats} onWatch={() => film.current?.watch()} />
        <Film ref={film} />
        <AppFrame />
        <UseCases />
        <Engine />
        <Console />
        <Statement />
        <Quickstart />
        <Limits />
      </main>
      <ClosingFooter version={stats?.version} />
    </div>
  );
}

function Hero({
  stats,
  onWatch,
}: {
  stats: PublicStats | null;
  onWatch: () => void;
}) {
  return (
    <section className="m-hero" aria-labelledby="hero-title">
      <div className="m-shell m-hero-grid">
        <div className="m-hero-copy">
          <h1 id="hero-title">Time-series storage for developers</h1>
          <p className="m-lede">
            Write points over HTTP and query them in SQL. Dashboards, alerts and
            API keys come in the same Rust binary.
          </p>
          <LiveStats stats={stats} />
        </div>
        <HeroCollage />
        <div className="m-cta">
          <Link className="btn btn-primary m-pill m-pill-xl" to="/login?demo=1">
            Try the live demo <ArrowRight size={18} aria-hidden />
          </Link>
          <a
            className="m-pill m-pill-lg m-pill-quiet"
            href="#film"
            onClick={(event) => {
              // A new tab or window still gets the plain link to the section.
              if (event.metaKey || event.ctrlKey || event.shiftKey) return;
              event.preventDefault();
              onWatch();
            }}
          >
            <Play size={15} aria-hidden /> Watch the intro{" "}
            <span className="m-pill-note">{INTRO_LENGTH}</span>
          </a>
          <Link className="m-cta-alt m-link" to="/signup">
            or start a free workspace
          </Link>
        </div>
      </div>
    </section>
  );
}

function LiveStats({ stats }: { stats: PublicStats | null }) {
  if (!stats) return null;
  const items = [
    `${count(stats.demo_points)} points in the demo`,
    stats.query_p95_ms !== null
      ? `${decimal(stats.query_p95_ms)} ms API p95`
      : null,
    `up ${uptime(stats.uptime_seconds)}`,
    `engine v${stats.version}`,
  ].filter(Boolean);
  return (
    <p
      className="m-live"
      title="Measured from this deployment just now. Server processing time only."
    >
      <span className="m-live-label">
        <span className="m-live-dot" aria-hidden />
        Live from this instance
      </span>
      {items.map((item) => (
        <span key={item}>{item}</span>
      ))}
    </p>
  );
}

/* ---------- the console at true size ---------- */

const SAVED = [
  { name: "p99 latency by service", meta: "http_requests · 9 ms", on: true },
  { name: "Error rate by route", meta: "http_requests · 6 ms" },
  { name: "CPU by host", meta: "cpu · 4 ms" },
  { name: "Disk used by node", meta: "disk · 3 ms" },
  { name: "Points written per minute", meta: "_internal · 2 ms" },
  { name: "Checkout requests", meta: "http_requests · 7 ms" },
  { name: "Memory by host", meta: "mem · 4 ms" },
  { name: "Queue depth", meta: "queue · 3 ms" },
  { name: "Slowest routes today", meta: "http_requests · 11 ms" },
  { name: "SSTables per bucket", meta: "_internal · 2 ms" },
];

function AppFrame() {
  return (
    <section className="m-section" id="product">
      <div className="m-shell">
        <div className="m-frame-head">
          <h2>
            The FluxDB query workspace.
            <span> Saved queries, charts and alerts.</span>
          </h2>
          <p>
            Saved queries on the left and the one you opened on the right, its
            chart drawn from the same SQL your API keys can run.{" "}
            <Link className="m-link" to="/login?demo=1">
              See it on a seeded fleet
            </Link>
          </p>
        </div>
        <div
          className="m-frame"
          role="img"
          aria-label="The FluxDB query workspace: a list of saved queries, and the p99 latency query open with its chart"
        >
          <div className="m-frame-bar">
            <span className="m-frame-crumbs">
              Showcase <i>/</i> <b>Production fleet</b> <i>/</i> Query workspace
            </span>
            <span className="m-frame-search">
              Search or jump to… <kbd>Ctrl K</kbd>
            </span>
          </div>
          <div className="m-frame-panes">
            <div className="m-frame-list">
              <p className="m-frame-label">Saved queries</p>
              <ul>
                {SAVED.map((query) => (
                  <li
                    key={query.name}
                    className={query.on ? "is-on" : undefined}
                  >
                    <strong>{query.name}</strong>
                    <span>{query.meta}</span>
                  </li>
                ))}
              </ul>
            </div>
            <div className="m-frame-open">
              <div className="m-frame-sql">
                <span>
                  <b>SELECT</b> MAX(latency_p99) <b>FROM</b> http_requests
                </span>
                <span>
                  <b>WHERE</b> $timeFilter <b>GROUP BY</b> time(&apos;1m&apos;),
                  service
                </span>
              </div>
              <div className="m-frame-run">
                <span className="m-piece-run">Run</span>
                <span>Last hour · 9 ms · 1,440 rows</span>
              </div>
              <div className="m-frame-chart">
                <MiniChart
                  title="p99 latency by service"
                  meta="1 minute buckets"
                  series={[
                    { name: "payments", values: PAYMENTS, slot: 2 },
                    { name: "checkout", values: CHECKOUT, slot: 1 },
                    { name: "search", values: SEARCH, slot: 3 },
                  ]}
                  max={210}
                  unit=" ms"
                  threshold={120}
                  badge={{ label: "Alerting", tone: "danger" }}
                />
              </div>
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}

const LABELS = {
  energy: "A day of campus demand in kilowatts, peaking at midday",
  vitals: "A heart-rate trace with regular beats",
  markets: "Ten 15-minute candlesticks, mostly rising",
} as const;

/** A small drawing of what each use-case app plots. */
function UseCaseChart({ kind }: { kind: "energy" | "vitals" | "markets" }) {
  const width = 200;
  const height = 64;
  if (kind === "markets") {
    const candles = [
      [24, 30, 20, 27],
      [27, 29, 22, 23],
      [23, 26, 18, 25],
      [25, 33, 24, 31],
      [31, 36, 29, 34],
      [34, 35, 27, 28],
      [28, 31, 25, 30],
      [30, 38, 29, 37],
      [37, 40, 33, 35],
      [35, 39, 34, 38],
    ];
    const y = (v: number) => height - ((v - 14) / 30) * height;
    return (
      <svg
        className="m-usecase-chart"
        viewBox={`0 0 ${width} ${height}`}
        role="img"
        aria-label={LABELS[kind]}
      >
        {candles.map(([open, high, low, close], i) => {
          const x = 10 + i * 20;
          return (
            <g key={i} className={close >= open ? "is-up" : "is-down"}>
              <line x1={x} x2={x} y1={y(high)} y2={y(low)} />
              <rect
                x={x - 5}
                width="10"
                y={y(Math.max(open, close))}
                height={Math.max(1.5, Math.abs(y(open) - y(close)))}
              />
            </g>
          );
        })}
      </svg>
    );
  }
  const points =
    kind === "energy"
      ? [
          8, 7, 7, 8, 12, 20, 28, 33, 35, 34, 32, 30, 31, 33, 34, 30, 24, 18,
          13, 10,
        ]
      : [
          20, 21, 20, 34, 12, 21, 20, 22, 20, 35, 11, 20, 21, 20, 33, 13, 21,
          20, 22, 20,
        ];
  const line = points
    .map(
      (v, i) =>
        `${((i * width) / (points.length - 1)).toFixed(1)},${(height - (v / 40) * height).toFixed(1)}`,
    )
    .join(" ");
  return (
    <svg
      className="m-usecase-chart"
      viewBox={`0 0 ${width} ${height}`}
      role="img"
      aria-label={LABELS[kind]}
    >
      {kind === "energy" && (
        <polygon
          className="m-usecase-area"
          points={`0,${height} ${line} ${width},${height}`}
        />
      )}
      <polyline className="m-usecase-line" points={line} />
    </svg>
  );
}

/* ---------- the statement: the page's one brand line ---------- */

function Statement() {
  return (
    <section
      className="m-section m-statement"
      aria-labelledby="statement-title"
    >
      <div className="m-shell">
        <LiquidType as="h2" className="m-statement-type">
          <span id="statement-title">An engine you can read.</span>
        </LiquidType>
        <p className="m-statement-fact">
          The storage engine is about 7,300 lines of Rust: the log, the
          memtable, the SSTables, compaction and the SQL layer, each tested by
          breaking it.
        </p>
      </div>
    </section>
  );
}

function UseCases() {
  const cases = [
    {
      sector: "Energy",
      title: "Campus energy monitor",
      path: "/energy",
      body: "Submeters in four buildings write a reading every five minutes; demand, solar output and the day's bill are queries.",
      query: "MEAN(kw) GROUP BY time($interval), building",
      chart: "energy" as const,
    },
    {
      sector: "Healthcare",
      title: "Ward vitals board",
      path: "/healthcare",
      body: "Bedside monitors write five vital signs a minute; the board scores every bed and alerts on the outliers.",
      query: "LAST(hr), LAST(spo2) GROUP BY bed",
      chart: "vitals" as const,
    },
    {
      sector: "Finance",
      title: "Crypto market board",
      path: "/markets",
      body: "Real one-minute candles from Coinbase, rolled up into 5- and 15-minute candlesticks when the chart asks.",
      query: "FIRST, MAX, MIN, LAST GROUP BY time('15m')",
      chart: "markets" as const,
    },
  ];
  return (
    <section className="m-section" id="use-cases">
      <div className="m-shell">
        <SectionHead
          title="Three apps already run on it."
          lede="Each is a Next.js app on Vercel that writes readings and runs SQL over HTTPS with a project API key, the way it would use Postgres."
        />
        <div className="m-rows">
          {cases.map((item) => (
            <article key={item.title} className="m-row">
              <span className="m-row-sector">{item.sector}</span>
              <div className="m-row-text">
                <h3>{item.title}</h3>
                <p>{item.body}</p>
              </div>
              <div className="m-row-visual">
                <UseCaseChart kind={item.chart} />
                <code className="m-row-query">{item.query}</code>
              </div>
              <a
                className="btn m-pill m-pill-sm m-pill-quiet"
                href={`${USE_CASES_URL}${item.path}`}
                target="_blank"
                rel="noreferrer noopener"
              >
                Try the app <ArrowUpRight size={14} aria-hidden />
              </a>
            </article>
          ))}
        </div>
      </div>
    </section>
  );
}

/* ---------- the pinned section: from a write to an answer ---------- */

function WriteVisual() {
  return (
    <div className="m-window">
      <div className="m-window-bar">
        <span>POST /api/ingest/v1/write?bucket=production</span>
      </div>
      <pre className="m-window-code">
        <code>
          <span className="is-dim">
            # line protocol, authorised by a project key
          </span>
          {"\n"}
          cpu,host=api-01 usage=42.8,cores=8i 1789142400{"\n"}
          cpu,host=api-02 usage=37.1,cores=8i 1789142400{"\n"}
          http_requests,service=checkout latency_p99=184.2
        </code>
      </pre>
      <div className="m-window-result">
        <span className="m-window-status">204 No Content</span>
        <span>3 points logged before the reply · 0.4 ms</span>
      </div>
    </div>
  );
}

function StoreVisual() {
  const stages = [
    {
      name: "Write-ahead log",
      detail: "Checksummed and synced before the request returns",
      rows: ["seq 48211 · cpu,host=api-01", "seq 48212 · cpu,host=api-02"],
    },
    {
      name: "Memtable",
      detail: "Sorted skip list, flushed at 4 MB",
      rows: ["cpu,host=api-01 → 1789142400", "cpu,host=api-02 → 1789142400"],
    },
    {
      name: "SSTables",
      detail: "Typed columns, LZ4 blocks, bloom filter per file",
      rows: ["L0 · 000127.sst · 2.1 MB", "L1 · 000119.sst · 8.4 MB"],
    },
  ];
  return (
    <div className="m-window m-window-path">
      {stages.map((stage, index) => (
        <div key={stage.name} className="m-stage">
          <div className="m-stage-head">
            <strong>{stage.name}</strong>
            <span>{stage.detail}</span>
          </div>
          <ul>
            {stage.rows.map((row) => (
              <li key={row}>{row}</li>
            ))}
          </ul>
          {index < stages.length - 1 && <i className="m-stage-arrow" />}
        </div>
      ))}
    </div>
  );
}

function QueryVisual() {
  return (
    <div className="m-window m-window-query">
      <pre className="m-window-code">
        <code>
          <b>SELECT</b> MAX(latency_p99) <b>FROM</b> http_requests{"\n"}
          <b>WHERE</b> $timeFilter <b>GROUP BY</b> time(&apos;1m&apos;), service
        </code>
      </pre>
      <div className="m-window-chart">
        <MiniChart
          title="p99 latency by service"
          meta="Last hour · 9 ms · 1,440 rows"
          series={[
            { name: "payments", values: PAYMENTS, slot: 2 },
            { name: "checkout", values: CHECKOUT, slot: 1 },
            { name: "search", values: SEARCH, slot: 3 },
          ]}
          max={210}
          unit=" ms"
          threshold={120}
        />
      </div>
    </div>
  );
}

const CHAPTERS: Chapter[] = [
  {
    title: "Write a point",
    body: "JSON or InfluxDB line protocol over HTTPS, authorised by a scoped project key. The point is in the log before the request returns.",
    visual: <WriteVisual />,
  },
  {
    title: "Keep it compact",
    body: "A sorted memtable flushes into immutable SSTables: typed columns, LZ4 blocks and bloom filters, merged in the background.",
    visual: <StoreVisual />,
  },
  {
    title: "Ask in SQL",
    body: "WHERE, aggregates and GROUP BY time('5m') with tags. Dashboards and monitors run the same queries you do.",
    visual: <QueryVisual />,
  },
];

function Engine() {
  return (
    <PinnedChapters
      id="engine"
      heading={
        <div className="m-head">
          <h2>From a write to an answer.</h2>
          <p>
            An LSM engine in Rust, small enough to read end to end. Each layer
            is a few hundred lines, and each is tested by breaking it.
          </p>
        </div>
      }
      chapters={CHAPTERS}
    />
  );
}

function Console() {
  const items = [
    {
      title: "Workspaces and roles",
      body: "Accounts, projects and buckets, with admin, member and viewer roles.",
    },
    {
      title: "Project API keys",
      body: "Scoped read and write tokens, stored as a hash and revocable at once.",
    },
    {
      title: "Dashboards",
      body: "Saved panels over live queries, with time ranges and variables.",
    },
    {
      title: "Monitors and alerts",
      body: "Threshold checks every minute, recording each change of state.",
    },
    {
      title: "Audit trail",
      body: "Every change to a project, by whom and when.",
    },
    {
      title: "Metrics about itself",
      body: "Request latency, point and file counts, Prometheus metrics, OpenAPI.",
    },
  ];
  const monitors = [
    {
      name: "payments p99 above 120 ms",
      state: "Alerting",
      tone: "alerting",
      since: "4 min",
    },
    {
      name: "checkout errors above 2%",
      state: "OK",
      tone: "ok",
      since: "2 h",
    },
    { name: "disk above 80%", state: "OK", tone: "ok", since: "6 d" },
  ];
  const audit = [
    ["Key created", "telegraf on api-01", "AL"],
    ["Monitor changed", "payments p99 threshold 150 → 120 ms", "LK"],
    ["Retention set", "metrics kept for 30 days", "AL"],
  ];
  return (
    <section className="m-section" id="console">
      <div className="m-shell m-console">
        <div>
          <SectionHead
            title="The console around the engine."
            lede="An engine on its own is a library. The console makes it something a team can use, from the same process on the same port."
          />
          <dl className="m-spec">
            {items.map(({ title, body }) => (
              <div key={title}>
                <dt>{title}</dt>
                <dd>{body}</dd>
              </div>
            ))}
          </dl>
        </div>
        <div
          className="m-frags"
          role="img"
          aria-label="Two pieces of the FluxDB console: the monitors list with one alerting, and the activity log"
        >
          <div className="m-frag">
            <div className="m-frag-head">
              <strong>Monitors</strong>
              <span>Evaluated every minute</span>
            </div>
            {monitors.map((monitor) => (
              <div key={monitor.name} className="m-frag-row">
                <span className={`m-state m-state-${monitor.tone}`}>
                  <i /> {monitor.state}
                </span>
                <span className="m-frag-name">{monitor.name}</span>
                <span className="m-frag-meta">{monitor.since}</span>
              </div>
            ))}
          </div>
          <div className="m-frag">
            <div className="m-frag-head">
              <strong>Activity</strong>
              <span>Newest first</span>
            </div>
            {audit.map(([action, detail, who]) => (
              <div key={action} className="m-frag-row">
                <span className="m-frag-who">{who}</span>
                <span className="m-frag-name">
                  <b>{action}</b> {detail}
                </span>
              </div>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}

const SNIPPETS: { id: string; label: string; code: string }[] = [
  {
    id: "curl",
    label: "curl",
    code: `# Write a point with a project API key from the console.
curl -X POST 'https://YOUR-DEPLOYMENT/api/ingest/v1/points?bucket=production' \\
  -H 'Authorization: Bearer fdbk_YOUR_KEY' \\
  -H 'Content-Type: application/json' \\
  -d '{"points":[{"measurement":"cpu",
        "tags":{"host":"api-01"},
        "timestamp":"1789142400000000000",
        "fields":{"usage":42.8}}]}'

# Then query it.
curl -X POST 'https://YOUR-DEPLOYMENT/api/ingest/v1/query' \\
  -H 'Authorization: Bearer fdbk_YOUR_KEY' \\
  -d '{"bucket":"production",
       "query":"SELECT MEAN(usage) FROM cpu WHERE $timeFilter GROUP BY time($interval), host"}'`,
  },
  {
    id: "line",
    label: "Line protocol",
    code: `# The format your metrics agent already speaks.
curl -X POST 'https://YOUR-DEPLOYMENT/api/ingest/v1/write?bucket=production&precision=s' \\
  -H 'Authorization: Bearer fdbk_YOUR_KEY' \\
  --data-binary '
cpu,host=api-01 usage=42.8,cores=8i 1789142400
http_requests,service=checkout requests=2412i,latency_p99=184.2 1789142400'`,
  },
  {
    id: "local",
    label: "Run locally",
    code: `git clone https://github.com/ShravanJanwade/FluxDB.git
cd FluxDB
node start-all.js

# Then open http://127.0.0.1:5173 and click "Try the demo instead".`,
  },
];

function Quickstart() {
  const [active, setActive] = useState(0);
  const [copied, setCopied] = useState(false);
  const snippet = SNIPPETS[active];

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(snippet.code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1600);
    } catch {
      // Clipboard access can be refused; the code stays selectable.
    }
  };

  return (
    <section className="m-section" id="quickstart">
      <div className="m-shell m-split">
        <SectionHead
          title="Your first point in one request."
          lede="Create a project API key in the console, then write and query over HTTPS. Timestamps are nanosecond strings; that is the only surprise in the API."
        >
          <p className="m-split-links">
            <Link className="m-link" to="/docs">
              Read the docs <ArrowRight size={14} aria-hidden />
            </Link>
            <a className="m-link" href="/api/v1/openapi.json">
              OpenAPI document
            </a>
          </p>
        </SectionHead>
        <div className="m-code">
          <div className="m-code-bar">
            <div
              className="m-tabs"
              role="tablist"
              aria-label="Quickstart"
              style={{ ["--tab-index" as string]: active }}
            >
              <span className="m-tabs-thumb" aria-hidden />
              {SNIPPETS.map((entry, index) => (
                <button
                  key={entry.id}
                  type="button"
                  role="tab"
                  aria-selected={index === active}
                  className={index === active ? "is-active" : undefined}
                  onClick={() => setActive(index)}
                >
                  {entry.label}
                </button>
              ))}
            </div>
            <button type="button" className="m-code-copy" onClick={copy}>
              {copied ? (
                <Check size={14} aria-hidden />
              ) : (
                <Copy size={14} aria-hidden />
              )}
              {copied ? "Copied" : "Copy"}
            </button>
          </div>
          <pre>
            <code>
              {snippet.code.split("\n").map((line, index) => (
                <span
                  key={index}
                  className={line.startsWith("#") ? "is-comment" : undefined}
                >
                  {line}
                  {"\n"}
                </span>
              ))}
            </code>
          </pre>
        </div>
      </div>
    </section>
  );
}

function Limits() {
  const limits = [
    [
      "Single node",
      "No clustering, replication or failover. One process owns a data directory.",
    ],
    [
      "Memory-bound reads",
      "Queries materialise SSTables in memory, so very large or high-cardinality data needs more work.",
    ],
    [
      "Not InfluxDB",
      "It accepts line protocol for writes. There is no Flux, InfluxQL parity or continuous queries.",
    ],
    [
      "Demo sleeps",
      "The hosted instance scales to zero when nobody is using it; the first visit after that takes a few seconds.",
    ],
  ];
  return (
    <section className="m-section" id="limits">
      <div className="m-shell">
        <SectionHead
          title="What FluxDB is not."
          lede="A single-node database built to be understood. Test capacity, backups and fault behaviour for your own workload before trusting it."
        />
        <div className="m-limits">
          {limits.map(([title, body]) => (
            <div key={title}>
              <h3>{title}</h3>
              <p>{body}</p>
            </div>
          ))}
        </div>
        <a
          className="m-pill m-pill-quiet m-limits-proof"
          href={`${REPOSITORY}/blob/master/docs/VERIFICATION.md`}
          target="_blank"
          rel="noreferrer noopener"
        >
          Read how it was tested <ArrowUpRight size={14} aria-hidden />
        </a>
      </div>
    </section>
  );
}

/* ---------- the close and the footer: one screen ---------- */

function ClosingFooter({ version }: { version?: string }) {
  const columns: {
    title: string;
    links: { label: string; href: string; external?: boolean }[];
  }[] = [
    {
      title: "Product",
      links: [
        { label: "Live demo", href: "/login?demo=1" },
        { label: "The films", href: "#film" },
        { label: "The console", href: "#product" },
        { label: "Storage engine", href: "#engine" },
        { label: "Use cases", href: "#use-cases" },
      ],
    },
    {
      title: "Developers",
      links: [
        { label: "Documentation", href: "/docs" },
        { label: "Quickstart", href: "#quickstart" },
        { label: "OpenAPI document", href: "/api/v1/openapi.json" },
        {
          label: "Architecture notes",
          href: `${REPOSITORY}/blob/master/docs/ARCHITECTURE.md`,
          external: true,
        },
      ],
    },
    {
      title: "Project",
      links: [
        { label: "GitHub", href: REPOSITORY, external: true },
        { label: "Use-case apps", href: USE_CASES_URL, external: true },
        { label: "Sign in", href: "/login" },
        { label: "Start a workspace", href: "/signup" },
      ],
    },
  ];
  return (
    <footer className="m-closing" aria-labelledby="closing-title">
      <div className="m-shell">
        <div className="m-closing-cta">
          <div>
            <h2 id="closing-title">Find the incident in one query.</h2>
            <p>
              The demo opens on a production fleet with a failing service in it,
              and a private sandbox you can write to.
            </p>
          </div>
          <Link className="m-pill m-pill-lg" to="/login?demo=1">
            Try the live demo <ArrowRight size={16} aria-hidden />
          </Link>
        </div>
        <p className="m-closing-word" aria-hidden="true">
          FluxDB
        </p>
        <div className="m-closing-links">
          <div className="m-closing-brand">
            <Logo size={20} />
            <p>
              A time-series database you can read end to end.
              {version ? ` Engine v${version}.` : ""}
            </p>
          </div>
          {columns.map((column) => (
            <nav key={column.title} aria-label={column.title}>
              <p className="m-closing-title">{column.title}</p>
              {column.links.map((link) =>
                link.href.startsWith("/") && !link.href.startsWith("/api") ? (
                  <Link key={link.label} to={link.href}>
                    {link.label}
                  </Link>
                ) : (
                  <a
                    key={link.label}
                    href={link.href}
                    {...(link.external
                      ? { target: "_blank", rel: "noreferrer noopener" }
                      : undefined)}
                  >
                    {link.label}
                    {link.external && <ArrowUpRight size={12} aria-hidden />}
                  </a>
                ),
              )}
            </nav>
          ))}
        </div>
        <div className="m-closing-legal">
          <span>FluxDB · open source, MIT licensed</span>
          <ThemeToggle compact />
        </div>
      </div>
    </footer>
  );
}

function SectionHead({
  title,
  lede,
  children,
}: {
  title: string;
  lede: string;
  children?: ReactNode;
}) {
  return (
    <div className="m-head">
      <h2>{title}</h2>
      <p>{lede}</p>
      {children}
    </div>
  );
}
