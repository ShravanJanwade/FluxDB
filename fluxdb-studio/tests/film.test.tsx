/**
 * The two films on the front page. jsdom plays nothing, so these drive the
 * events a browser would send and check what the page does with them.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
} from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { Film } from "../src/marketing/film";

const play = vi.fn();
const load = vi.fn();
const pause = vi.fn();

beforeEach(() => {
  play.mockResolvedValue(undefined);
  vi.spyOn(HTMLMediaElement.prototype, "play").mockImplementation(play);
  vi.spyOn(HTMLMediaElement.prototype, "load").mockImplementation(load);
  vi.spyOn(HTMLMediaElement.prototype, "pause").mockImplementation(pause);
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  for (const mock of [play, load, pause]) mock.mockReset();
});

function films() {
  const { container } = render(
    <MemoryRouter>
      <Film />
    </MemoryRouter>,
  );
  const [intro, onCall] = container.querySelectorAll("video");
  if (!onCall) throw new Error("there should be two films");
  const onStage = () => container.querySelector(".m-film-reel.is-on video");
  return { container, intro, onCall, onStage };
}

const button = (name: RegExp) => screen.getByRole("button", { name });
const introPoster = () => button(/watch the film: what is fluxdb/i);
const onCallPoster = () => button(/watch the film: on call/i);
const focused = () => document.activeElement;

/** The films hand over once full screen has closed, so the end takes a moment. */
const end = (video: HTMLVideoElement) =>
  act(async () => {
    fireEvent.ended(video);
  });

describe("the films", () => {
  it("download nothing until someone presses play", () => {
    const { intro, onCall } = films();

    for (const video of [intro, onCall]) {
      expect(video.preload).toBe("none");
      expect(video.controls).toBe(false);
      expect(video.querySelector('track[kind="captions"]')).toBeTruthy();
    }
    expect(play).not.toHaveBeenCalled();
  });

  it("put the intro on stage first", () => {
    const { intro, onStage } = films();

    expect(onStage()).toBe(intro);
    expect(screen.getByRole("list", { name: "Films" }).textContent).toMatch(
      /0:37.*What is FluxDB\?.*2:32.*On Call!/,
    );
  });

  it("keep the poster up until the first frame is ready", () => {
    const { intro } = films();
    const cover = introPoster();

    fireEvent.click(cover);
    expect(play).toHaveBeenCalledTimes(1);
    expect(cover.getAttribute("aria-busy")).toBe("true");
    expect(cover.className).not.toContain("is-off");

    fireEvent.playing(intro);
    expect(cover.className).toContain("is-off");
    expect(intro.controls).toBe(true);
    expect(focused()).toBe(intro);
  });

  it("lift the poster once time is moving, when Safari leaves out playing", () => {
    const { intro } = films();
    const cover = introPoster();
    fireEvent.click(cover);

    // The seek to a start reports a time too, before there is a frame to show.
    fireEvent.timeUpdate(intro);
    expect(cover.className).not.toContain("is-off");

    Object.defineProperties(intro, {
      paused: { value: false },
      readyState: { value: 4 },
    });
    fireEvent.timeUpdate(intro);
    expect(cover.className).toContain("is-off");
    expect(intro.controls).toBe(true);
  });

  it("start at a chapter's mark, once there is a film to seek in", () => {
    const { intro } = films();

    fireEvent.click(button(/from http to a dashboard/i));
    expect(play).toHaveBeenCalledTimes(1);
    expect(intro.currentTime).toBe(0);

    fireEvent.loadedMetadata(intro);
    expect(intro.currentTime).toBe(16.5);
    const mark = (name: RegExp) => button(name).getAttribute("aria-current");
    expect(mark(/from http to a dashboard/i)).toBe("true");
    expect(mark(/where it fits/i)).toBeNull();
  });

  it("start at the last mark that was asked for", () => {
    const { intro } = films();
    const seek = vi.spyOn(intro, "currentTime", "set");

    fireEvent.click(button(/where it fits/i));
    fireEvent.click(button(/^0:00 *what is fluxdb/i));
    fireEvent.loadedMetadata(intro);
    expect(seek).not.toHaveBeenCalled();
  });

  it("say when one didn't load, and try again from the same place", () => {
    const { intro } = films();
    fireEvent.click(button(/where it fits/i));
    fireEvent.error(intro);

    const note = () =>
      screen
        .getAllByRole("status")
        .map((status) => status.textContent)
        .join("");
    expect(note()).toContain("didn’t load");
    fireEvent.click(button(/did not load/i));
    expect(load).toHaveBeenCalledTimes(1);
    expect(play).toHaveBeenCalledTimes(2);
    expect(note()).toBe("");

    fireEvent.loadedMetadata(intro);
    expect(intro.currentTime).toBeCloseTo(24.5, 1);
  });

  it("hand the stage and the focus to the second film when the intro ends", async () => {
    const { intro, onCall, onStage } = films();
    fireEvent.click(introPoster());
    fireEvent.playing(intro);
    await end(intro);

    expect(onStage()).toBe(onCall);
    expect(focused()).toBe(onCallPoster());
    expect(button(/checkout looks green/i).getAttribute("aria-current")).toBe(
      "true",
    );
    // It waits there: the second film is a longer download, so it is asked for.
    expect(play).toHaveBeenCalledTimes(1);

    fireEvent.click(onCallPoster());
    expect(play.mock.contexts[1]).toBe(onCall);
  });

  it("move on only once full screen has closed", async () => {
    const { intro, onCall, onStage } = films();
    let closed = () => {};
    const leave = vi.fn(
      () => new Promise<void>((resolve) => (closed = resolve)),
    );
    Object.assign(document, { exitFullscreen: leave });
    Object.defineProperty(document, "fullscreenElement", {
      configurable: true,
      value: intro,
    });

    fireEvent.click(introPoster());
    fireEvent.playing(intro);
    expect(leave).not.toHaveBeenCalled();
    await end(intro);
    expect(leave).toHaveBeenCalledTimes(1);
    // Nothing behind a full-screen film can take focus, so the page waits.
    expect(onStage()).toBe(intro);
    expect(focused()).toBe(intro);

    await act(async () => closed());
    expect(onStage()).toBe(onCall);
    expect(focused()).toBe(onCallPoster());

    Reflect.deleteProperty(document, "fullscreenElement");
    Reflect.deleteProperty(document, "exitFullscreen");
  });

  it("pause one when the other is picked, and carry on with it later", () => {
    const { intro, onCall, onStage } = films();
    fireEvent.click(introPoster());
    fireEvent.playing(intro);
    intro.currentTime = 9;

    fireEvent.click(button(/checkout looks green/i));
    expect(pause.mock.contexts).toEqual([intro]);
    expect(onStage()).toBe(onCall);
    expect(play.mock.contexts[1]).toBe(onCall);

    fireEvent.click(button(/a hot studio/i));
    expect(pause.mock.contexts).toEqual([intro, onCall]);
    expect(onStage()).toBe(intro);
    expect(play.mock.contexts[2]).toBe(intro);
    expect(intro.currentTime).toBe(9);
  });

  it("share one choice of captions, from the button or the browser's own menu", () => {
    const lists = new WeakMap<object, EventTarget & { 0: { mode: string } }>();
    vi.spyOn(
      HTMLMediaElement.prototype,
      "textTracks",
      "get",
    ).mockImplementation(function (this: HTMLMediaElement) {
      const list =
        lists.get(this) ??
        Object.assign(new EventTarget(), { 0: { mode: "disabled" } });
      lists.set(this, list);
      return list as unknown as TextTrackList;
    });
    const { intro, onCall } = films();
    const modes = () => [intro, onCall].map((v) => v.textTracks[0].mode);
    const captions = button(/^captions$/i);

    fireEvent.click(captions);
    expect(modes()).toEqual(["showing", "showing"]);
    expect(captions.getAttribute("aria-pressed")).toBe("true");

    intro.textTracks[0].mode = "disabled";
    fireEvent(intro.textTracks, new Event("change"));
    expect(modes()).toEqual(["disabled", "disabled"]);
    expect(captions.getAttribute("aria-pressed")).toBe("false");
  });

  it("end by handing over to the same incident in the demo", async () => {
    const { onCall } = films();
    fireEvent.click(button(/checkout looks green/i));
    fireEvent.playing(onCall);
    await end(onCall);

    const demo = () =>
      screen.queryByRole("link", { name: /try the live demo/i });
    expect(demo()?.getAttribute("href")).toBe(
      "/login?demo=1&next=%2Fapp%2Fp%2Fdemofluxdb99%2Fdashboards",
    );

    fireEvent.click(button(/watch again/i));
    expect(play).toHaveBeenCalledTimes(2);
    expect(demo()).toBeNull();
  });
});
