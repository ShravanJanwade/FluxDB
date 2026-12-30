/**
 * The film: "Rewind to 02:24", three minutes on one slow checkout.
 *
 * Nothing downloads until someone presses play. The poster is a still of the
 * film's dial with its moving parts left off. They are drawn here instead, so
 * the dial winds back under the pointer and keeps rewinding while the film
 * loads. Below it the chapters are a time axis, in proportion, and the line
 * along it ends in a dot at the newest moment, as every chart here does.
 */

import {
  forwardRef,
  useEffect,
  useImperativeHandle,
  useRef,
  useState,
} from "react";
import { Link } from "react-router-dom";
import { ArrowRight, Play, RotateCcw, Subtitles } from "lucide-react";
import film from "../assets/film/fluxdb-film.mp4";
import captions from "../assets/film/captions.en.vtt?no-inline";
import poster from "../assets/film/poster-1600.webp";
import posterSmall from "../assets/film/poster-960.webp";

const SECONDS = 176;

/** How long the film runs, for the button that starts it. */
export const FILM_LENGTH = clock(SECONDS);

/** The film's own marks, in seconds. */
const CHAPTERS = [
  { at: 0, title: "Rewind to 02:24" },
  { at: 18, title: "One process" },
  { at: 37, title: "Writing metrics" },
  { at: 55, title: "Finding the peak" },
  { at: 73, title: "The shared timeline" },
  { at: 93, title: "Inside the engine" },
  { at: 114, title: "The restart test" },
  { at: 133, title: "Sharing the dashboard" },
  { at: 153, title: "Where it fits" },
].map((chapter, index, all) => ({
  ...chapter,
  end: all[index + 1]?.at ?? SECONDS,
}));

const AXIS = CHAPTERS.map(({ at, end }) => `minmax(0, ${end - at}fr)`).join(
  " ",
);

/** A chapter opens on a flash of light. A jump lands just past it. */
const FLASH = 0.34;

/**
 * The shared fleet's dashboard, where the film's incident is on the chart. The
 * id is the server's DEMO_PROJECT_ID: the plain demo link opens the visitor's
 * own sandbox, which has no incident in it.
 */
const INCIDENT = `/login?demo=1&next=${encodeURIComponent("/app/p/demofluxdb99/dashboards")}`;

export interface FilmHandle {
  /** Brings the film on screen and plays it. */
  watch: () => void;
}

/**
 * poster   nothing is downloaded until someone presses play
 * loading  the poster stays up until the first frame is ready
 * on       the browser's own controls: seek, volume, speed, full screen
 * ended    the film's last line is "pick a spike", so the demo follows
 * failed   the poster again, with a way to retry
 */
type Phase = "poster" | "loading" | "on" | "ended" | "failed";

export const Film = forwardRef<FilmHandle>(function Film(_props, ref) {
  const section = useRef<HTMLElement>(null);
  const stage = useRef<HTMLDivElement>(null);
  const video = useRef<HTMLVideoElement>(null);
  const after = useRef<HTMLDivElement>(null);
  const takeFocus = useRef(false);
  const start = useRef(0);
  const [phase, setPhase] = useState<Phase>("poster");
  const [time, setTime] = useState(0);
  const [captioned, setCaptioned] = useState(false);
  const [pictured, setPictured] = useState(false);

  /** Plays from a mark, or carries on from where the film is when `from` is null. */
  const play = (from: number | null, focus: boolean) => {
    const node = video.current;
    if (!node) return;
    takeFocus.current = focus;
    if (phase === "failed") node.load();
    if (from !== null) {
      // Before the film's header arrives there is nothing to seek in yet.
      if (node.readyState > 0) node.currentTime = from;
      else start.current = from;
      setTime(from);
    }
    // A film that has already played starts again without its poster.
    if (phase === "ended") setPhase("on");
    else if (phase !== "on") setPhase("loading");
    node.play().catch((error: DOMException) => {
      // A browser that refuses sound without another press gets its own play button.
      if (error.name === "NotAllowedError") setPhase("on");
      else if (error.name !== "AbortError") setPhase("failed");
    });
  };

  /** The first frame is up, so the poster lifts. */
  const reveal = () => {
    setPhase("on");
    if (takeFocus.current) video.current?.focus({ preventScroll: true });
    takeFocus.current = false;
  };

  const bringIntoView = (
    target: HTMLElement | null,
    block: ScrollLogicalPosition,
  ) => {
    const still =
      window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches === true;
    target?.scrollIntoView({ behavior: still ? "auto" : "smooth", block });
  };

  useImperativeHandle(ref, () => ({
    watch: () => {
      const top = section.current?.getBoundingClientRect().top ?? 0;
      const bottom = stage.current?.getBoundingClientRect().bottom ?? 0;
      // The heading comes along when the screen has room for it and the whole film.
      if (bottom - top < window.innerHeight - 24)
        bringIntoView(section.current, "start");
      else bringIntoView(stage.current, "center");
      play(phase === "on" ? null : 0, true);
    },
  }));

  // The browser's own menu can switch captions too, so the button follows the track.
  useEffect(() => {
    const tracks = video.current?.textTracks;
    if (!tracks?.addEventListener) return;
    const follow = () => setCaptioned(tracks[0]?.mode === "showing");
    tracks.addEventListener("change", follow);
    return () => tracks.removeEventListener("change", follow);
  }, []);

  useEffect(() => {
    if (phase === "ended" && stage.current?.contains(document.activeElement))
      after.current?.focus({ preventScroll: true });
  }, [phase]);

  const toggleCaptions = () => {
    const track = video.current?.textTracks[0];
    if (track) track.mode = captioned ? "disabled" : "showing";
  };

  const waiting =
    phase === "poster" || phase === "loading" || phase === "failed";
  const cover = [
    "m-film-poster",
    pictured && "is-pictured",
    phase === "loading" && "is-loading",
    !waiting && "is-off",
  ];

  return (
    <section
      className="m-section m-film"
      id="film"
      ref={section}
      aria-labelledby="film-title"
    >
      <div className="m-shell m-film-grid">
        <div className="m-film-copy">
          <h2 id="film-title">Go back to the minute checkout slowed down.</h2>
          <div>
            <p>
              Checkout looks healthy now. One SQL query finds the minute it
              wasn&apos;t, then a crash test shows which writes survive. The
              traffic is simulated, and the same incident is in the{" "}
              <Link className="m-link" to={INCIDENT}>
                live demo
              </Link>
              .
            </p>
            <button
              type="button"
              className="m-film-cc"
              aria-pressed={captioned}
              onClick={toggleCaptions}
            >
              <Subtitles size={16} aria-hidden /> Captions
            </button>
          </div>
        </div>

        <div className="m-film-side">
          <div className="m-film-stage" ref={stage}>
            <video
              ref={video}
              src={film}
              preload="none"
              playsInline
              controls={phase === "on"}
              tabIndex={phase === "on" ? 0 : -1}
              aria-label="FluxDB film: Rewind to 02:24"
              onLoadedMetadata={(event) => {
                if (start.current)
                  event.currentTarget.currentTime = start.current;
                start.current = 0;
              }}
              onPlaying={reveal}
              onTimeUpdate={(event) => {
                const { currentTime, paused, readyState, seeking } =
                  event.currentTarget;
                // A failed load reports 0:00, which would lose the chapter to retry from.
                if (readyState > 0) setTime(currentTime);
                // Safari can leave out "playing" when a film starts with a seek.
                const due = phase === "loading" || takeFocus.current;
                if (due && !paused && !seeking && readyState > 2) reveal();
              }}
              onEnded={(event) => {
                leaveFullScreen(event.currentTarget);
                setPhase("ended");
              }}
              onError={() => setPhase("failed")}
            >
              <track
                kind="captions"
                src={captions}
                srcLang="en"
                label="English"
              />
            </video>

            <button
              type="button"
              className={cover.filter(Boolean).join(" ")}
              aria-label={
                phase === "failed"
                  ? "The film did not load. Try again"
                  : `Watch the film: Rewind to 02:24. ${FILM_LENGTH}, with captions`
              }
              aria-busy={phase === "loading"}
              onClick={() => play(phase === "failed" ? time : 0, true)}
            >
              <img
                src={poster}
                srcSet={`${posterSmall} 960w, ${poster} 1600w`}
                sizes="(min-width: 1440px) 954px, (min-width: 1280px) 66vw, 90vw"
                width={1600}
                height={900}
                alt=""
                loading="lazy"
                decoding="async"
                onLoad={() => setPictured(true)}
              />
              <Dial />
              <span className="m-film-face">
                {phase === "failed" ? (
                  <RotateCcw aria-hidden />
                ) : (
                  <Play aria-hidden />
                )}
                <span>{FILM_LENGTH}</span>
              </span>
            </button>
            {/* Always in the page, so a screen reader hears the message arrive. */}
            <p className="m-film-note" role="status">
              {phase === "failed" && "The film didn’t load. Try again."}
            </p>

            {phase === "ended" && (
              <div
                className="m-film-after"
                ref={after}
                tabIndex={-1}
                role="group"
                aria-labelledby="film-after-title"
              >
                <p id="film-after-title">
                  Your turn. Pick a spike, and rewind.
                </p>
                <p>The same incident is on the demo&apos;s dashboard.</p>
                <div>
                  <Link className="m-pill m-pill-lg" to={INCIDENT}>
                    Try the live demo <ArrowRight size={16} aria-hidden />
                  </Link>
                  <button
                    type="button"
                    className="m-pill m-pill-lg m-film-again"
                    onClick={() => play(0, true)}
                  >
                    <RotateCcw size={15} aria-hidden /> Watch again
                  </button>
                </div>
              </div>
            )}
          </div>

          <ol
            className="m-film-axis"
            aria-label="Chapters"
            style={{ ["--axis" as string]: AXIS }}
          >
            {CHAPTERS.map((chapter) => {
              const done = Math.min(
                1,
                Math.max(0, (time - chapter.at) / (chapter.end - chapter.at)),
              );
              const now =
                phase !== "poster" && time >= chapter.at && time < chapter.end;
              return (
                <li key={chapter.at}>
                  <button
                    type="button"
                    className={`m-film-mark${now ? " is-now" : ""}`}
                    aria-current={now ? "true" : undefined}
                    onClick={() => {
                      bringIntoView(stage.current, "nearest");
                      play(chapter.at && chapter.at + FLASH, false);
                    }}
                  >
                    <i style={{ ["--done" as string]: done }} />
                    <span className="m-film-at">{clock(chapter.at)}</span>
                    <span>{chapter.title}</span>
                  </button>
                </li>
              );
            })}
          </ol>
        </div>
      </div>
    </section>
  );
});

/**
 * The parts of the poster's dial that turn: its ticks, its notch and the marker
 * outside it, in the poster's own units measured from the dial's centre.
 */
function Dial() {
  return (
    <span className="m-film-dial" aria-hidden>
      <svg viewBox="-460 -460 920 920">
        <defs>
          <radialGradient id="film-marker">
            <stop stopColor="#ff7740" />
            <stop offset="1" stopColor="#ff7740" stopOpacity="0" />
          </radialGradient>
        </defs>
        <g
          fill="none"
          stroke="#182436"
          strokeOpacity="0.63"
          strokeDashoffset="0.25"
        >
          <circle
            r="342.5"
            strokeWidth="5"
            pathLength="360"
            strokeDasharray="0.5 3.5"
          />
          <circle
            r="337"
            strokeWidth="16"
            pathLength="360"
            strokeDasharray="0.5 19.5"
          />
        </g>
        <path d="M0-327v51" stroke="#080e19" strokeWidth="18" />
        <path d="M0-326v49" stroke="#ff7740" strokeWidth="10" />
        <circle cy="-383" r="8" fill="#ff7740" />
        <circle cy="-295" r="55" fill="url(#film-marker)" opacity="0.4" />
        <circle cy="-377" r="69" fill="url(#film-marker)" opacity="0.5" />
      </svg>
    </span>
  );
}

function clock(seconds: number) {
  return `${Math.floor(seconds / 60)}:${String(Math.floor(seconds % 60)).padStart(2, "0")}`;
}

/** The film ends on black, so full screen hands back to the page and its next step. */
function leaveFullScreen(
  node: HTMLVideoElement & {
    webkitDisplayingFullscreen?: boolean;
    webkitExitFullscreen?: () => void;
  },
) {
  if (document.fullscreenElement === node) void document.exitFullscreen();
  else if (node.webkitDisplayingFullscreen) node.webkitExitFullscreen?.();
}
