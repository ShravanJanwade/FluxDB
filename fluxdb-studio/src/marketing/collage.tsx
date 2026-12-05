/**
 * The hero's collage: three sets of pieces of the real console (a query
 * and its chart, a monitor that has fired, points arriving with a project
 * key) that crossfade every 2.8 s. The pieces are drawn at one design size
 * and scaled as a whole, so a phone sees the same picture smaller rather
 * than a reflowed one.
 */

import { useEffect, useRef, useState, type CSSProperties } from "react";
import { Play } from "lucide-react";
import { LoopPause, useCollageCycle } from "./moments";

const CANVAS = { width: 628, height: 716 };

type Box = { left: number; top: number; width: number; height?: number };

function place({ left, top, width, height }: Box): CSSProperties {
  return {
    left: `${left}%`,
    top: `${top}%`,
    width: `${width}%`,
    height: height === undefined ? undefined : `${height}%`,
  };
}

/* ---------- a small chart, drawn the way the console draws one ---------- */

type Series = { name: string; values: number[]; slot: number };

export function MiniChart({
  title,
  meta,
  series,
  max,
  unit,
  threshold,
  window: alertWindow,
  badge,
}: {
  title: string;
  meta: string;
  series: Series[];
  max: number;
  unit: string;
  threshold?: number;
  window?: [number, number];
  badge?: { label: string; tone: "danger" | "neutral" };
}) {
  const width = 400;
  const height = 160;
  const count = series[0].values.length;
  const x = (i: number) => (i * width) / (count - 1);
  const y = (v: number) => height - (v / max) * height;
  const percent = (value: number, of: number) => `${(value / of) * 100}%`;
  // Newest values at the right edge, stepped apart so none overprint.
  const ends = series
    .map((entry) => {
      const last = entry.values[count - 1];
      return { ...entry, last, at: y(last), labelAt: y(last) };
    })
    .sort((a, b) => a.at - b.at);
  ends.forEach((end, index) => {
    if (index > 0) end.labelAt = Math.max(end.at, ends[index - 1].labelAt + 15);
  });
  return (
    <>
      <div className="m-piece-head">
        <div>
          <strong>{title}</strong>
          <span>{meta}</span>
        </div>
        {badge && (
          <span className={`m-piece-badge is-${badge.tone}`}>
            {badge.label}
          </span>
        )}
      </div>
      <div className="m-piece-plot">
        <svg viewBox={`0 0 ${width} ${height}`} preserveAspectRatio="none">
          {alertWindow && (
            <rect
              x={x(alertWindow[0])}
              y="0"
              width={x(alertWindow[1]) - x(alertWindow[0])}
              height={height}
              className="m-plot-window"
            />
          )}
          {[0.25, 0.5, 0.75].map((f) => (
            <line
              key={f}
              x1="0"
              x2={width}
              y1={height * f}
              y2={height * f}
              className="m-plot-grid"
              vectorEffect="non-scaling-stroke"
            />
          ))}
          {threshold !== undefined && (
            <line
              x1="0"
              x2={width}
              y1={y(threshold)}
              y2={y(threshold)}
              className="m-plot-threshold"
              vectorEffect="non-scaling-stroke"
            />
          )}
          {[...series].reverse().map((entry) => (
            <polyline
              key={entry.name}
              points={entry.values
                .map((v, i) => `${x(i).toFixed(1)},${y(v).toFixed(1)}`)
                .join(" ")}
              className="m-plot-line"
              style={{ stroke: `var(--series-${entry.slot})` }}
              vectorEffect="non-scaling-stroke"
            />
          ))}
        </svg>
        {ends.map((end) => (
          <span key={end.name}>
            <i
              className="m-plot-dot"
              style={{
                top: percent(end.at, height),
                background: `var(--series-${end.slot})`,
              }}
            />
            <span
              className="m-plot-end"
              style={{
                top: percent(end.labelAt, height),
                color: `color-mix(in oklab, var(--series-${end.slot}) 68%, var(--m-ink))`,
              }}
            >
              {end.last}
              {unit}
            </span>
          </span>
        ))}
      </div>
      <div className="m-piece-legend">
        {series.map((entry) => (
          <span key={entry.name}>
            <i style={{ background: `var(--series-${entry.slot})` }} />
            {entry.name}
          </span>
        ))}
        {threshold !== undefined && (
          <span className="m-piece-threshold">
            threshold {threshold}
            {unit}
          </span>
        )}
      </div>
    </>
  );
}

export const PAYMENTS = [
  38, 41, 37, 44, 40, 43, 39, 42, 45, 41, 38, 43, 40, 44, 58, 96, 148, 186, 172,
  150, 128, 104, 82, 64, 52, 46, 42, 45, 40, 43, 39, 41,
];
export const CHECKOUT = PAYMENTS.map(
  (_, i) => 30 + ((i * 7) % 9) + (i > 15 ? 6 : 0),
);
export const SEARCH = PAYMENTS.map((_, i) => 18 + ((i * 5) % 7));

/* ---------- set one: a query and what it found ---------- */

function QuerySet() {
  return (
    <>
      <div className="m-piece" style={place({ left: 4, top: 5, width: 55 })}>
        <div className="m-piece-head">
          <div>
            <strong>Query workspace</strong>
            <span>production · last hour</span>
          </div>
        </div>
        <pre className="m-piece-sql">
          <code>
            <b>SELECT</b> MAX(latency_p99){"\n"}
            <b>FROM</b> http_requests{"\n"}
            <b>WHERE</b> $timeFilter{"\n"}
            <b>GROUP BY</b> time(&apos;1m&apos;), service
          </code>
        </pre>
        <div className="m-piece-foot">
          <span className="m-piece-run">
            <Play size={10} strokeWidth={2.25} aria-hidden /> Run
          </span>
          <span className="m-piece-mono">9 ms · 1,440 rows</span>
        </div>
      </div>
      <div className="m-piece" style={place({ left: 63, top: 8, width: 33 })}>
        <div className="m-piece-table">
          <div className="is-head">
            <span>service</span>
            <span>max p99</span>
          </div>
          <div className="is-hot">
            <span>payments</span>
            <span>186 ms</span>
          </div>
          <div>
            <span>checkout</span>
            <span>44 ms</span>
          </div>
          <div>
            <span>search</span>
            <span>24 ms</span>
          </div>
        </div>
      </div>
      <div
        className="m-piece m-piece-chart"
        style={place({ left: 18, top: 46, width: 78, height: 50 })}
      >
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
        />
      </div>
    </>
  );
}

/* ---------- set two: a monitor that fired ---------- */

function AlertSet() {
  const changes = [
    { time: "21:04", from: "OK", to: "Alerting", tone: "danger" },
    { time: "19:41", from: "Alerting", to: "OK", tone: "ok" },
    { time: "19:37", from: "OK", to: "Alerting", tone: "danger" },
  ];
  return (
    <>
      <div className="m-piece" style={place({ left: 4, top: 6, width: 52 })}>
        <div className="m-piece-head">
          <div>
            <strong>payments p99 above 120 ms</strong>
            <span>Evaluated every minute</span>
          </div>
          <span className="m-piece-badge is-danger">
            <i /> Alerting
          </span>
        </div>
        <dl className="m-piece-facts">
          <div>
            <dt>Query</dt>
            <dd>MAX(latency_p99) WHERE service = &apos;payments&apos;</dd>
          </div>
          <div>
            <dt>Fires when</dt>
            <dd>above 120 ms for 3 minutes</dd>
          </div>
          <div>
            <dt>Last value</dt>
            <dd className="is-danger">186 ms</dd>
          </div>
        </dl>
      </div>
      <div className="m-piece" style={place({ left: 60, top: 9, width: 36 })}>
        <div className="m-piece-head">
          <div>
            <strong>Alert history</strong>
            <span>Newest first</span>
          </div>
        </div>
        <ol className="m-piece-history">
          {changes.map((change) => (
            <li key={change.time}>
              <span className="m-piece-mono">{change.time}</span>
              <span>
                {change.from} →{" "}
                <b className={`is-${change.tone}`}>{change.to}</b>
              </span>
            </li>
          ))}
        </ol>
      </div>
      <div
        className="m-piece m-piece-chart"
        style={place({ left: 4, top: 48, width: 92, height: 48 })}
      >
        <MiniChart
          title="payments · p99 latency"
          meta="Last hour"
          series={[{ name: "payments", values: PAYMENTS, slot: 2 }]}
          max={210}
          unit=" ms"
          threshold={120}
          window={[16, 21]}
          badge={{ label: "Fired at 21:04", tone: "danger" }}
        />
      </div>
    </>
  );
}

/* ---------- set three: points arriving with a project key ---------- */

function WriteSet() {
  const writes = [
    12, 14, 13, 15, 18, 17, 16, 19, 22, 21, 20, 24, 23, 22, 26, 25,
  ];
  const peak = Math.max(...writes);
  return (
    <>
      <div
        className="m-piece m-piece-code"
        style={place({ left: 4, top: 5, width: 60 })}
      >
        <div className="m-piece-code-head">
          <span>Line protocol</span>
          <span>204 No Content</span>
        </div>
        <pre>
          <code>
            <span className="is-dim">
              $ curl -X POST …/write?bucket=production
            </span>
            {"\n"}
            {"  "}-H &apos;Authorization: Bearer fdbk_9f2c…&apos;{"\n"}
            cpu,host=api-01 usage=42.8,cores=8i{"\n"}
            http_requests,service=checkout{"\n"}
            {"  "}requests=2412i,latency_p99=184.2
          </code>
        </pre>
      </div>
      <div className="m-piece" style={place({ left: 68, top: 8, width: 28 })}>
        <div className="m-piece-head">
          <div>
            <strong>telegraf on api-01</strong>
            <span>Project API key</span>
          </div>
        </div>
        <dl className="m-piece-facts is-stacked">
          <div>
            <dt>Key</dt>
            <dd className="m-piece-mono">fdbk_9f2c…a71e</dd>
          </div>
          <div>
            <dt>Scopes</dt>
            <dd>
              <span className="m-piece-tag">write</span>
            </dd>
          </div>
          <div>
            <dt>Last used</dt>
            <dd>just now</dd>
          </div>
        </dl>
      </div>
      <div className="m-piece" style={place({ left: 4, top: 55, width: 34 })}>
        <div className="m-piece-head">
          <div>
            <strong>cpu</strong>
            <span>Measurement</span>
          </div>
        </div>
        <dl className="m-piece-facts is-stacked">
          <div>
            <dt>Fields</dt>
            <dd className="m-piece-mono">usage float · cores int</dd>
          </div>
          <div>
            <dt>Tags</dt>
            <dd className="m-piece-mono">host · region</dd>
          </div>
        </dl>
      </div>
      <div
        className="m-piece m-piece-grain"
        style={place({ left: 42, top: 50, width: 54, height: 46 })}
      >
        <div className="m-piece-head">
          <div>
            <strong>production</strong>
            <span>Bucket · kept 30 days</span>
          </div>
        </div>
        <div className="m-piece-stats">
          <div>
            <span>Points</span>
            <b>1,284,120</b>
          </div>
          <div>
            <span>SSTables</span>
            <b>12</b>
          </div>
          <div>
            <span>On disk</span>
            <b>18.4 MB</b>
          </div>
        </div>
        <div className="m-piece-bars" aria-hidden>
          {writes.map((value, index) => (
            <i key={index} style={{ height: `${(value / peak) * 100}%` }} />
          ))}
        </div>
        <span className="m-piece-caption">Points written per minute</span>
      </div>
    </>
  );
}

const SETS = [QuerySet, AlertSet, WriteSet];

export function HeroCollage() {
  const frame = useRef<HTMLDivElement>(null);
  const [scale, setScale] = useState(1);
  const { index, paused, setPaused, cycling } = useCollageCycle(
    SETS.length,
    frame,
  );

  // The pieces are laid out on one design canvas and scaled to the space,
  // so a phone shows the same composition, smaller.
  useEffect(() => {
    const node = frame.current;
    if (!node || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect;
      setScale(
        Math.min(width / CANVAS.width, height / CANVAS.height || Infinity),
      );
    });
    observer.observe(node);
    return () => observer.disconnect();
  }, []);

  return (
    <div className="m-collage" ref={frame} style={{ ["--k" as string]: scale }}>
      <div
        className={`m-collage-canvas${cycling ? " is-cycling" : ""}`}
        style={{
          width: CANVAS.width,
          height: CANVAS.height,
          transform: `translate(-50%, -50%) scale(${scale})`,
        }}
        role="img"
        aria-label="Pieces of the FluxDB console: a SQL query and the latency chart it draws, a monitor that has fired, and points written with a project API key"
      >
        {SETS.map((Set, setIndex) => (
          <div
            key={setIndex}
            className={`m-collage-set${setIndex === index ? " is-on" : ""}`}
            aria-hidden={setIndex !== index}
          >
            <Set />
          </div>
        ))}
      </div>
      <LoopPause paused={paused} onToggle={() => setPaused((now) => !now)} />
    </div>
  );
}
