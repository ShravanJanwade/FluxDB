/**
 * The front page's moving parts, each adapted from a moment in the taste
 * kit (liquid-type, pinned-chapters and the collage loop of its triptych
 * hero) and rewritten as React so they mount and unmount with the route.
 *
 * Every one of them rests: under reduced motion, on a touch screen where the
 * effect needs a pointer, on a screen too small to hold it, or before the
 * script runs, the content is plain, complete and readable.
 */

import {
  useEffect,
  useRef,
  useState,
  type ReactNode,
  type RefObject,
} from "react";
import { Pause, Play } from "lucide-react";

function prefersReducedMotion() {
  return (
    typeof window !== "undefined" &&
    window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches === true
  );
}

/* ---------------------------------------------------------------------------
   The collage loop: sets of pieces that crossfade every 2.8 s
   ------------------------------------------------------------------------ */

/**
 * Cycles through `count` sets while the collage is on screen, the tab is
 * visible, the visitor has not paused it and motion is allowed. Returns the
 * set to show and the pause control's state.
 */
export function useCollageCycle(
  count: number,
  host: RefObject<HTMLElement | null>,
  interval = 2800,
) {
  const [index, setIndex] = useState(0);
  const [paused, setPaused] = useState(false);
  const [cycling, setCycling] = useState(false);
  const visible = useRef(true);

  useEffect(() => {
    // A phone holds the first set: the loop is for a screen with room to
    // watch it, and its pause control would crowd the button below.
    const phone = window.matchMedia?.("(max-width: 639px)")?.matches === true;
    if (count < 2 || prefersReducedMotion() || phone) return;
    const node = host.current;
    const observer =
      node && typeof IntersectionObserver !== "undefined"
        ? new IntersectionObserver(
            ([entry]) => {
              visible.current = entry.isIntersecting;
            },
            { threshold: 0.2 },
          )
        : null;
    if (node) observer?.observe(node);
    const timer = window.setInterval(() => {
      if (paused || document.hidden || !visible.current) return;
      setCycling(true);
      setIndex((current) => (current + 1) % count);
    }, interval);
    return () => {
      window.clearInterval(timer);
      observer?.disconnect();
    };
  }, [count, host, interval, paused]);

  return { index, paused, setPaused, cycling };
}

/** The round pause control a looping visual must carry. */
export function LoopPause({
  paused,
  onToggle,
}: {
  paused: boolean;
  onToggle: () => void;
}) {
  return (
    <button
      type="button"
      className="m-loop-pause"
      onClick={onToggle}
      aria-label={paused ? "Play the product tour" : "Pause the product tour"}
      aria-pressed={paused}
    >
      {paused ? (
        <Play size={12} strokeWidth={2} aria-hidden />
      ) : (
        <Pause size={12} strokeWidth={2} aria-hidden />
      )}
    </button>
  );
}

/* ---------------------------------------------------------------------------
   liquid-type: a very large word that ripples under the pointer
   ------------------------------------------------------------------------ */

let filterId = 0;

/**
 * The word is plain text at rest. While the pointer crosses it, one SVG
 * turbulence filter displaces the letters as if seen through water, and the
 * ripple decays back to crisp type within about a second. The filter is
 * attached only while the ripple is alive, so it costs nothing at rest, and
 * it never reflows: the text stays selectable and the layout never moves.
 * Touch screens and reduced motion get the plain word.
 */
export function LiquidType({
  children,
  as: Tag = "p",
  className,
  strength = 1,
}: {
  children: ReactNode;
  as?: "p" | "h2";
  className?: string;
  strength?: number;
}) {
  const host = useRef<HTMLDivElement>(null);
  const type = useRef<HTMLElement>(null);

  useEffect(() => {
    const root = host.current;
    const word = type.current;
    if (!root || !word) return;
    const coarse = window.matchMedia?.("(pointer: coarse)")?.matches === true;
    if (
      prefersReducedMotion() ||
      coarse ||
      typeof SVGFEDisplacementMapElement === "undefined"
    ) {
      return;
    }
    const push = Math.min(1.6, Math.max(0.3, strength));
    const ns = "http://www.w3.org/2000/svg";
    const id = `m-liquid-${++filterId}`;
    const svg = document.createElementNS(ns, "svg");
    svg.setAttribute("width", "0");
    svg.setAttribute("height", "0");
    svg.setAttribute("aria-hidden", "true");
    svg.style.cssText = "position:absolute;pointer-events:none";
    svg.innerHTML = `<filter id="${id}" x="-5%" y="-20%" width="110%" height="140%" color-interpolation-filters="sRGB"><feTurbulence type="fractalNoise" baseFrequency="0.006 0.013" numOctaves="1" seed="7"/><feDisplacementMap in="SourceGraphic" scale="0" xChannelSelector="R" yChannelSelector="G"/></filter>`;
    document.body.append(svg);
    const turbulence = svg.querySelector("feTurbulence");
    const displacement = svg.querySelector("feDisplacementMap");
    let energy = 0;
    let frame = 0;
    let on = false;
    let last: { x: number; y: number } | null = null;
    let clock = 0;
    let across = 0.5;

    const apply = () => {
      const scale = Math.min(44, energy) * push;
      if (scale < 0.6) {
        if (on) {
          word.style.filter = "";
          on = false;
        }
        return false;
      }
      displacement?.setAttribute("scale", scale.toFixed(1));
      // The map drifts with the pointer and the clock, so the ripple flows.
      const dx = 0.006 + (across - 0.5) * 0.002;
      const dy = 0.013 + Math.sin(clock / 700) * 0.003;
      turbulence?.setAttribute(
        "baseFrequency",
        `${dx.toFixed(4)} ${dy.toFixed(4)}`,
      );
      if (!on) {
        word.style.filter = `url(#${id})`;
        on = true;
      }
      return true;
    };
    const tick = (now: number) => {
      frame = 0;
      clock = now;
      energy *= 0.93;
      if (apply()) frame = requestAnimationFrame(tick);
      else energy = 0;
    };
    const move = (event: PointerEvent) => {
      const box = word.getBoundingClientRect();
      const x = event.clientX - box.left;
      const y = event.clientY - box.top;
      const inside =
        x > -box.width * 0.04 &&
        x < box.width * 1.04 &&
        y > -box.height * 0.2 &&
        y < box.height * 1.2;
      if (!inside) {
        last = null;
        return;
      }
      across = Math.min(1, Math.max(0, x / box.width));
      if (last) {
        const speed = Math.hypot(
          event.clientX - last.x,
          event.clientY - last.y,
        );
        energy = Math.min(44, energy + Math.min(9, speed * 0.3) * 0.8);
      }
      last = { x: event.clientX, y: event.clientY };
      if (!frame) frame = requestAnimationFrame(tick);
    };
    const leave = () => {
      last = null;
    };
    root.addEventListener("pointermove", move, { passive: true });
    root.addEventListener("pointerleave", leave);
    return () => {
      root.removeEventListener("pointermove", move);
      root.removeEventListener("pointerleave", leave);
      if (frame) cancelAnimationFrame(frame);
      word.style.filter = "";
      svg.remove();
    };
  }, [strength]);

  return (
    <div ref={host} className="m-liquid" data-moment="liquid-type">
      <Tag
        ref={type as RefObject<HTMLParagraphElement & HTMLHeadingElement>}
        className={className}
      >
        {children}
      </Tag>
    </div>
  );
}

/* ---------------------------------------------------------------------------
   pinned-chapters: a section that holds while its steps open one at a time
   ------------------------------------------------------------------------ */

export type Chapter = {
  title: string;
  body: string;
  visual: ReactNode;
};

/**
 * From 1024px on a screen at least 640px tall the section is two screens
 * tall and its stage sticks for one screen of scroll: the step in hand opens
 * its lines at the left and the shared frame at the right crossfades to that
 * step's picture. Everywhere else, and under reduced motion, it rests as one
 * row per step: text left, picture right (stacked on a phone).
 */
export function PinnedChapters({
  id,
  heading,
  chapters,
}: {
  id: string;
  heading: ReactNode;
  chapters: Chapter[];
}) {
  const section = useRef<HTMLElement>(null);
  const [live, setLive] = useState(false);
  const [active, setActive] = useState(0);

  useEffect(() => {
    const fits = () =>
      !prefersReducedMotion() &&
      window.matchMedia?.("(min-width: 1024px)")?.matches === true &&
      window.innerHeight >= 640;
    let timer = 0;
    const sync = () => setLive(fits());
    sync();
    const onResize = () => {
      window.clearTimeout(timer);
      timer = window.setTimeout(sync, 120);
    };
    window.addEventListener("resize", onResize);
    const reduced = window.matchMedia?.("(prefers-reduced-motion: reduce)");
    reduced?.addEventListener?.("change", sync);
    return () => {
      window.removeEventListener("resize", onResize);
      reduced?.removeEventListener?.("change", sync);
      window.clearTimeout(timer);
    };
  }, []);

  useEffect(() => {
    if (!live) return;
    let frame = 0;
    const measure = () => {
      frame = 0;
      const node = section.current;
      if (!node) return;
      const box = node.getBoundingClientRect();
      const travel = Math.max(1, box.height - window.innerHeight);
      const progress = Math.min(1, Math.max(0, -box.top / travel));
      setActive(
        Math.min(chapters.length - 1, Math.floor(progress * chapters.length)),
      );
    };
    const onScroll = () => {
      if (!frame) frame = requestAnimationFrame(measure);
    };
    measure();
    window.addEventListener("scroll", onScroll, { passive: true });
    return () => {
      window.removeEventListener("scroll", onScroll);
      if (frame) cancelAnimationFrame(frame);
    };
  }, [live, chapters.length]);

  return (
    <section
      ref={section}
      id={id}
      data-moment="pinned-chapters"
      className={`m-section m-chapters${live ? " is-live" : ""}`}
    >
      <div className="m-shell m-chapters-grid">
        <div className="m-chapters-text">
          {heading}
          <ol className="m-chapters-steps">
            {chapters.map((chapter, index) => (
              <li
                key={chapter.title}
                className={`m-chapters-step${
                  live && index === active ? " is-on" : ""
                }`}
              >
                <h3>{chapter.title}</h3>
                <p>
                  <span>{chapter.body}</span>
                </p>
                {!live && (
                  <div className="m-chapters-visual">{chapter.visual}</div>
                )}
              </li>
            ))}
          </ol>
        </div>
        {live && (
          <div className="m-chapters-frame" aria-hidden>
            {chapters.map((chapter, index) => (
              <div
                key={chapter.title}
                className={`m-chapters-visual${
                  index === active ? " is-on" : ""
                }${index < active ? " is-past" : ""}`}
              >
                {chapter.visual}
              </div>
            ))}
          </div>
        )}
      </div>
    </section>
  );
}
