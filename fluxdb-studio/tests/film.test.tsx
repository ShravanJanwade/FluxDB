/**
 * The film on the front page. jsdom plays nothing, so these drive the events a
 * browser would send and check what the page does with them.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { Film } from "../src/marketing/film";

const play = vi.fn();
const load = vi.fn();

beforeEach(() => {
  play.mockResolvedValue(undefined);
  vi.spyOn(HTMLMediaElement.prototype, "play").mockImplementation(play);
  vi.spyOn(HTMLMediaElement.prototype, "load").mockImplementation(load);
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  play.mockReset();
  load.mockReset();
});

function film() {
  const { container } = render(
    <MemoryRouter>
      <Film />
    </MemoryRouter>,
  );
  const video = container.querySelector("video");
  if (!video) throw new Error("the film has no video element");
  return { container, video };
}

const poster = () => screen.getByRole("button", { name: /watch the film/i });
const chapter = (name: RegExp) => screen.getByRole("button", { name });

describe("the film", () => {
  it("downloads nothing until someone presses play", () => {
    const { video } = film();

    expect(video.preload).toBe("none");
    expect(video.controls).toBe(false);
    expect(play).not.toHaveBeenCalled();
    expect(video.querySelector('track[kind="captions"]')).toBeTruthy();
  });

  it("keeps the poster up until the first frame is ready", () => {
    const { container, video } = film();
    const cover = poster();

    fireEvent.click(cover);
    expect(play).toHaveBeenCalledTimes(1);
    expect(cover.getAttribute("aria-busy")).toBe("true");
    expect(cover.className).not.toContain("is-off");

    fireEvent.playing(video);
    expect(cover.className).toContain("is-off");
    expect(video.controls).toBe(true);
    expect(container.ownerDocument.activeElement).toBe(video);
  });

  it("lifts the poster once time is moving, when Safari leaves out playing", () => {
    const { video } = film();
    const cover = poster();
    fireEvent.click(cover);

    // The seek to a start reports a time too, before there is a frame to show.
    fireEvent.timeUpdate(video);
    expect(cover.className).not.toContain("is-off");

    Object.defineProperties(video, {
      paused: { value: false },
      readyState: { value: 4 },
    });
    fireEvent.timeUpdate(video);
    expect(cover.className).toContain("is-off");
    expect(video.controls).toBe(true);
  });

  it("starts at the last mark that was asked for", () => {
    const { video } = film();
    const seek = vi.spyOn(video, "currentTime", "set");

    fireEvent.click(chapter(/the restart test/i));
    fireEvent.click(chapter(/^0:00/));
    fireEvent.loadedMetadata(video);
    expect(seek).not.toHaveBeenCalled();
  });

  it("starts at a chapter's mark, once there is a film to seek in", () => {
    const { video } = film();

    fireEvent.click(chapter(/the restart test/i));
    expect(play).toHaveBeenCalledTimes(1);
    expect(video.currentTime).toBe(0);

    fireEvent.loadedMetadata(video);
    expect(video.currentTime).toBeCloseTo(114, 0);
    expect(
      chapter(/the restart test/i).getAttribute("aria-current"),
    ).toBeTruthy();
    expect(chapter(/one process/i).getAttribute("aria-current")).toBeNull();
  });

  it("says when the film didn't load, and tries again from the same place", () => {
    const { video } = film();
    fireEvent.click(chapter(/the restart test/i));
    fireEvent.error(video);

    expect(screen.getByRole("status").textContent).toContain("didn’t load");
    fireEvent.click(screen.getByRole("button", { name: /did not load/i }));
    expect(load).toHaveBeenCalledTimes(1);
    expect(play).toHaveBeenCalledTimes(2);
    expect(screen.getByRole("status").textContent).toBe("");

    fireEvent.loadedMetadata(video);
    expect(video.currentTime).toBeCloseTo(114, 0);
  });

  it("leaves full screen at the end, where its next step is", () => {
    const { video } = film();
    const leave = vi.fn();
    Object.assign(document, { exitFullscreen: leave });
    Object.defineProperty(document, "fullscreenElement", {
      configurable: true,
      value: video,
    });

    fireEvent.click(poster());
    fireEvent.playing(video);
    expect(leave).not.toHaveBeenCalled();
    fireEvent.ended(video);
    expect(leave).toHaveBeenCalledTimes(1);

    Reflect.deleteProperty(document, "fullscreenElement");
    Reflect.deleteProperty(document, "exitFullscreen");
  });

  it("ends by handing over to the same incident in the demo", () => {
    const { video } = film();
    fireEvent.click(poster());
    fireEvent.playing(video);
    fireEvent.ended(video);

    const demo = screen.getByRole("link", { name: /try the live demo/i });
    expect(demo.getAttribute("href")).toBe(
      "/login?demo=1&next=%2Fapp%2Fp%2Fdemofluxdb99%2Fdashboards",
    );

    fireEvent.click(screen.getByRole("button", { name: /watch again/i }));
    expect(play).toHaveBeenCalledTimes(2);
    expect(
      screen.queryByRole("link", { name: /try the live demo/i }),
    ).toBeNull();
  });
});
