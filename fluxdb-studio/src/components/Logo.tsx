/** Wordmark and glyph. The glyph is a time series set on an ink square, ending
 *  in a dot: the newest point, which is what a time-series database is asked
 *  for more than anything else. It takes its colours from the theme, so it is
 *  ink on paper in light mode and paper on ink in dark mode. */

export function LogoGlyph({ size = 28 }: { size?: number }) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 32 32"
      role="img"
      aria-label="FluxDB"
      className="logo-glyph"
    >
      <rect
        width="32"
        height="32"
        rx="7.5"
        fill="var(--logo-ink, var(--text))"
      />
      <path
        d="M5.5 20.5 H9.5 L12.75 12 L16.5 23.5 L20 9.5 L23 17.5"
        fill="none"
        stroke="var(--logo-paper, var(--surface))"
        strokeWidth="2.1"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <circle
        cx="26.25"
        cy="17.5"
        r="2.05"
        fill="var(--logo-paper, var(--surface))"
      />
    </svg>
  );
}

export function Logo({
  size = 28,
  showWordmark = true,
}: {
  size?: number;
  showWordmark?: boolean;
}) {
  return (
    <span className="logo">
      <LogoGlyph size={size} />
      {showWordmark && (
        <span className="logo-word">
          Flux<span>DB</span>
        </span>
      )}
    </span>
  );
}
