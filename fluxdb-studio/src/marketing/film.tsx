/**
 * The films: a 37-second intro, "What is FluxDB?", and then "On Call!", two and
 * a half minutes on one slow checkout.
 *
 * They share one stage, and the intro is on it first. Nothing downloads until
 * someone presses play. When the intro ends, the stage wipes to the second
 * film's poster with the stripes both films cut on, so one press carries on.
 * Below the stage the chapters are a time axis, in proportion, and the line
 * along it ends in a dot at the newest moment, as every chart here does.
 */

import {
  forwardRef,
  useEffect,
  useImperativeHandle,
  useRef,
  useState,
  type ReactNode,
  type SyntheticEvent,
} from "react";
import { Link } from "react-router-dom";
import { ArrowRight, Play, RotateCcw, Subtitles } from "lucide-react";
import intro from "../assets/film/fluxdb-intro.mp4";
import introCaptions from "../assets/film/intro.en.vtt?no-inline";
import introPoster from "../assets/film/intro-1600.webp";
import introPosterSmall from "../assets/film/intro-960.webp";
import introThumb from "../assets/film/intro-320.webp";
import onCall from "../assets/film/fluxdb-on-call.mp4";
import onCallCaptions from "../assets/film/on-call.en.vtt?no-inline";
import onCallPoster from "../assets/film/on-call-1600.webp";
import onCallPosterSmall from "../assets/film/on-call-960.webp";
import onCallThumb from "../assets/film/on-call-320.webp";

interface FilmInfo {
  title: string;
  about: string;
  seconds: number;
  src: string;
  captions: string;
  poster: string;
  posterSmall: string;
  thumb: string;
  /** Marks to a line on a phone, where the axis wraps. */
  across: number;
  /** The film's own cuts, in seconds, each just before the line that opens it. */
  chapters: { at: number; title: string }[];
}

const FILMS: FilmInfo[] = [
  {
    title: "What is FluxDB?",
    about: "A hot studio, eight readings and one alert.",
    seconds: 37,
    src: intro,
    captions: introCaptions,
    poster: introPoster,
    posterSmall: introPosterSmall,
    thumb: introThumb,
    across: 2,
    chapters: [
      { at: 0, title: "What is FluxDB?" },
      { at: 6.38, title: "A reading and a timestamp" },
      { at: 16.5, title: "From HTTP to a dashboard" },
      { at: 24.54, title: "Where it fits" },
    ],
  },
  {
    title: "On Call!",
    about: "Checkout looks green. A customer disagrees.",
    seconds: 152,
    src: onCall,
    captions: onCallCaptions,
    poster: onCallPoster,
    posterSmall: onCallPosterSmall,
    thumb: onCallThumb,
    across: 3,
    chapters: [
      { at: 0, title: "The ticket" },
      { at: 20, title: "Rewind" },
      { at: 40, title: "Six services" },
      { at: 57.9, title: "The suspect" },
      { at: 74, title: "A new problem" },
      { at: 85.25, title: "Storage engine" },
      { at: 99.9, title: "Restart test" },
      { at: 116.8, title: "One process" },
      { at: 140.85, title: "The verdict" },
    ],
  },
];

/** How long the intro runs, for the button that starts it. */
export const INTRO_LENGTH = clock(FILMS[0].seconds);

/**
 * The shared fleet's dashboard, where the second film's incident is on the
 * chart. The id is the server's DEMO_PROJECT_ID: the plain demo link opens the
 * visitor's own sandbox, which has no incident in it.
 */
const INCIDENT = `/login?demo=1&next=${encodeURIComponent("/app/p/demofluxdb99/dashboards")}`;

export interface FilmHandle {
  /** Brings the intro on screen and plays it. */
  watch: () => void;
}

/**
 * poster   nothing is downloaded until someone presses play
 * loading  the poster stays up until the first frame is ready
 * on       the browser's own controls: seek, volume, speed, full screen
 * ended    the stage moves on: to the second film, then to the demo
 * failed   the poster again, with a way to retry
 */
type Phase = "poster" | "loading" | "on" | "ended" | "failed";

/** One film: where it is, what it is doing, and how it starts and stops. */
function useReel(film: FilmInfo, onEnd?: () => void) {
  const video = useRef<HTMLVideoElement>(null);
  const cover = useRef<HTMLButtonElement>(null);
  /** Set when the film should take focus once it plays, with a ring or not. */
  const takeFocus = useRef<{ ring: boolean } | null>(null);
  const start = useRef(0);
  const [phase, setPhase] = useState<Phase>("poster");
  const [time, setTime] = useState(0);

  /** Plays from a mark, or carries on from where the film is when `from` is null. */
  const play = (from: number | null, focus: boolean) => {
    const node = video.current;
    if (!node) return;
    takeFocus.current = focus ? { ring: hasRing() } : null;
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

  /** Carries on, tries again from where it failed, or starts from the top. */
  const resume = (focus: boolean) =>
    play(phase === "on" ? null : phase === "failed" ? time : 0, focus);

  /** The other film is taking the stage. */
  const leave = () => {
    video.current?.pause();
    if (phase === "loading") setPhase("poster");
  };

  /** The first frame is up, so the poster lifts. */
  const reveal = () => {
    setPhase("on");
    if (takeFocus.current) passFocus(video.current, takeFocus.current.ring);
    takeFocus.current = null;
  };

  const events = {
    onLoadedMetadata: (event: SyntheticEvent<HTMLVideoElement>) => {
      if (start.current) event.currentTarget.currentTime = start.current;
      start.current = 0;
    },
    onPlaying: reveal,
    onTimeUpdate: (event: SyntheticEvent<HTMLVideoElement>) => {
      const { currentTime, paused, readyState, seeking } = event.currentTarget;
      // A failed load reports 0:00, which would lose the chapter to retry from.
      if (readyState > 0) setTime(currentTime);
      // Safari can leave out "playing" when a film starts with a seek.
      const due = phase === "loading" || takeFocus.current;
      if (due && !paused && !seeking && readyState > 2) reveal();
    },
    onEnded: async (event: SyntheticEvent<HTMLVideoElement>) => {
      await leaveFullScreen(event.currentTarget);
      setPhase("ended");
      onEnd?.();
    },
    onError: () => setPhase("failed"),
  };

  return { film, video, cover, phase, time, play, resume, leave, events };
}

type Reel = ReturnType<typeof useReel>;

export const Film = forwardRef<FilmHandle>(function Film(_props, ref) {
  const section = useRef<HTMLElement>(null);
  const stage = useRef<HTMLDivElement>(null);
  const after = useRef<HTMLDivElement>(null);
  const [current, setCurrent] = useState(0);
  const [move, setMove] = useState<"next" | "back">();
  const [captioned, setCaptioned] = useState(false);
  const first = useReel(FILMS[0], () => show(1));
  const second = useReel(FILMS[1]);
  const reels = [first, second];
  const { video, cover, phase } = reels[current];
  const ended = phase === "ended";

  const show = (index: number) => {
    if (index === current) return;
    reels[current].leave();
    setMove(index > current ? "next" : "back");
    setCurrent(index);
  };

  useImperativeHandle(ref, () => ({
    watch: () => {
      const top = section.current?.getBoundingClientRect().top ?? 0;
      const bottom = stage.current?.getBoundingClientRect().bottom ?? 0;
      // The heading comes along when the screen has room for it and the whole film.
      if (bottom - top < window.innerHeight - 24)
        bringIntoView(section.current, "start");
      else bringIntoView(stage.current, "center");
      show(0);
      first.resume(true);
    },
  }));

  // What had focus has just left the stage, so focus goes to what is on it now.
  useEffect(() => {
    if (!stage.current?.contains(document.activeElement)) return;
    const next = ended ? after : phase === "on" ? video : cover;
    passFocus(next.current, hasRing());
  }, [current, ended]);

  /** One choice, for both films. */
  const caption = (on: boolean) => {
    setCaptioned(on);
    for (const reel of reels) {
      const track = reel.video.current?.textTracks[0];
      if (track) track.mode = on ? "showing" : "disabled";
    }
  };

  // The browser's own menu can switch captions too, so the button follows it.
  useEffect(() => {
    const lists = reels.flatMap((reel) => reel.video.current?.textTracks ?? []);
    const follow = (event: Event) =>
      caption((event.currentTarget as TextTrackList)[0]?.mode === "showing");
    for (const list of lists) list.addEventListener("change", follow);
    return () => {
      for (const list of lists) list.removeEventListener("change", follow);
    };
  }, []);

  return (
    <section
      className="m-section m-film"
      id="film"
      ref={section}
      aria-labelledby="film-title"
    >
      <div className="m-shell m-film-grid">
        <div className="m-film-copy">
          <h2 id="film-title">FluxDB in 37 seconds, then a night on call.</h2>
          <p>
            The data in both films is simulated. The second one&apos;s incident
            is also in the{" "}
            <Link className="m-link" to={INCIDENT}>
              live demo
            </Link>
            , so you can find the spike yourself.
          </p>
        </div>

        <div className="m-film-stage" ref={stage} data-move={move}>
          <Layer reel={first} on={current === 0} />
          <Layer reel={second} on={current === 1}>
            {second.phase === "ended" && (
              <div
                className="m-film-after"
                ref={after}
                tabIndex={-1}
                role="group"
                aria-labelledby="film-after-title"
              >
                <p id="film-after-title">
                  Your turn. <br /> Find the spike.
                </p>
                <p>The same incident is on the demo&apos;s dashboard.</p>
                <div>
                  <Link className="m-pill m-pill-lg" to={INCIDENT}>
                    Try the live demo <ArrowRight size={16} aria-hidden />
                  </Link>
                  <button
                    type="button"
                    className="m-pill m-pill-lg m-film-again"
                    onClick={() => second.play(0, true)}
                  >
                    <RotateCcw size={15} aria-hidden /> <span>Watch again</span>
                  </button>
                </div>
              </div>
            )}
          </Layer>
          {move && <span className="m-film-wipe" key={current} aria-hidden />}
        </div>

        <ol className="m-film-picks" aria-label="Films">
          {reels.map((reel, index) => (
            <li key={reel.film.title}>
              <button
                type="button"
                className={`m-film-pick${index === current ? " is-now" : ""}`}
                aria-current={index === current ? "true" : undefined}
                onClick={() => {
                  bringIntoView(stage.current, "nearest");
                  show(index);
                  reel.resume(false);
                }}
              >
                <span className="m-film-thumb">
                  <img
                    src={reel.film.thumb}
                    width={320}
                    height={180}
                    alt=""
                    loading="lazy"
                    decoding="async"
                  />
                  <span>{clock(reel.film.seconds)}</span>
                </span>
                <strong>{reel.film.title}</strong>
                <span>{reel.film.about}</span>
              </button>
            </li>
          ))}
        </ol>

        <button
          type="button"
          className="m-film-cc"
          aria-pressed={captioned}
          onClick={() => caption(!captioned)}
        >
          <Subtitles size={16} aria-hidden /> Captions
        </button>

        <div className="m-film-axes">
          {reels.map((reel, index) => (
            <Axis
              key={reel.film.title}
              reel={reel}
              on={index === current}
              onPick={(at) => {
                bringIntoView(stage.current, "nearest");
                reel.play(at, false);
              }}
            />
          ))}
        </div>
      </div>
    </section>
  );
});

/** A film and its poster. The one that is not on stage waits behind, hidden. */
function Layer({
  reel: { film, video, cover, phase, resume, events },
  on,
  children,
}: {
  reel: Reel;
  on: boolean;
  children?: ReactNode;
}) {
  const [pictured, setPictured] = useState(false);
  const waiting =
    phase === "poster" || phase === "loading" || phase === "failed";
  const classes = [
    "m-film-poster",
    pictured && "is-pictured",
    phase === "loading" && "is-loading",
    !waiting && "is-off",
  ];
  const length = clock(film.seconds);

  return (
    <div className={`m-film-reel${on ? " is-on" : ""}`}>
      <video
        ref={video}
        src={film.src}
        preload="none"
        playsInline
        controls={phase === "on"}
        tabIndex={phase === "on" ? 0 : -1}
        aria-label={`FluxDB film: ${film.title}`}
        {...events}
      >
        <track
          kind="captions"
          src={film.captions}
          srcLang="en"
          label="English"
        />
      </video>

      <button
        type="button"
        ref={cover}
        className={classes.filter(Boolean).join(" ")}
        aria-label={
          phase === "failed"
            ? "The film did not load. Try again"
            : `Watch the film: ${film.title} ${length}, with captions`
        }
        aria-busy={phase === "loading"}
        onClick={() => resume(true)}
      >
        <img
          src={film.poster}
          srcSet={`${film.posterSmall} 960w, ${film.poster} 1600w`}
          sizes="(min-width: 1440px) 954px, (min-width: 1280px) 66vw, 90vw"
          width={1600}
          height={900}
          alt=""
          loading="lazy"
          decoding="async"
          onLoad={() => setPictured(true)}
        />
        <span className="m-film-tag">
          {phase === "failed" ? (
            <RotateCcw aria-hidden />
          ) : (
            <Play aria-hidden />
          )}
          <span>{length}</span>
          <i />
        </span>
      </button>
      {/* Always in the page, so a screen reader hears the message arrive. */}
      <p className="m-film-note" role="status">
        {phase === "failed" && "The film didn’t load. Try again."}
      </p>
      {children}
    </div>
  );
}

/** One film's chapters, each as wide as it is long. */
function Axis({
  reel: { film, phase, time },
  on,
  onPick,
}: {
  reel: Reel;
  on: boolean;
  onPick: (at: number) => void;
}) {
  const chapters = film.chapters.map((chapter, index) => ({
    ...chapter,
    end: film.chapters[index + 1]?.at ?? film.seconds,
  }));
  return (
    <ol
      className={`m-film-axis${on ? " is-on" : ""}`}
      aria-label={`Chapters of ${film.title}`}
      style={{
        ["--axis" as string]: chapters
          .map(({ at, end }) => `minmax(0, ${(end - at).toFixed(2)}fr)`)
          .join(" "),
        ["--across" as string]: film.across,
      }}
    >
      {chapters.map(({ at, end, title }) => {
        const done = Math.min(1, Math.max(0, (time - at) / (end - at)));
        const now = phase !== "poster" && time >= at && time < end;
        return (
          <li key={at}>
            <button
              type="button"
              className={`m-film-mark${now ? " is-now" : ""}`}
              aria-current={now ? "true" : undefined}
              onClick={() => onPick(at)}
            >
              <i style={{ ["--done" as string]: done }} />
              <span className="m-film-at">{clock(at)}</span>
              <span>{title}</span>
            </button>
          </li>
        );
      })}
    </ol>
  );
}

function clock(seconds: number) {
  const whole = Math.round(seconds);
  return `${Math.floor(whole / 60)}:${String(whole % 60).padStart(2, "0")}`;
}

function bringIntoView(
  target: HTMLElement | null,
  block: ScrollLogicalPosition,
) {
  const still =
    window.matchMedia?.("(prefers-reduced-motion: reduce)")?.matches === true;
  target?.scrollIntoView({ behavior: still ? "auto" : "smooth", block });
}

/** Whether what has focus shows a ring, as it does for someone on a keyboard. */
function hasRing() {
  return document.activeElement?.matches(":focus-visible") ?? false;
}

/** Left to itself, Safari would ring a film that was started by tapping a link. */
function passFocus(node: HTMLElement | null, focusVisible: boolean) {
  const options: FocusOptions & { focusVisible: boolean } = {
    preventScroll: true,
    focusVisible,
  };
  node?.focus(options);
}

/**
 * Both films end on ink, so full screen hands back to the page and its next
 * step. Until it has closed, nothing outside the film can be seen or focused.
 */
async function leaveFullScreen(
  node: HTMLVideoElement & {
    webkitDisplayingFullscreen?: boolean;
    webkitExitFullscreen?: () => void;
  },
) {
  if (document.fullscreenElement === node)
    await document.exitFullscreen().catch(() => {});
  else if (node.webkitDisplayingFullscreen) node.webkitExitFullscreen?.();
}
