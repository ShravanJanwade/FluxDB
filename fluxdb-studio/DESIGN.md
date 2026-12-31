# FluxDB studio design

The front page, sign-in, console, docs and assistant share one stylesheet of
tokens (`src/styles/tokens.css`). Change a token there and every surface moves
with it. `tests/contrast.test.ts` measures text and status colours and every
foreground and background pairing in the stylesheets against WCAG AA, so a
palette change cannot quietly ship unreadable text.

## The idea

FluxDB is a time-series database, so the interface borrows from a timetable:
warm paper, near-black ink, hairline rules instead of shadows, and tabular
figures wherever a number is read. The signature is in the charts: every line
ends in its newest value, because the newest point is what a time-series
database is asked for most. The logo makes the same point: a trace on an ink
square that ends in a dot.

## Colour

| Role | Light | Dark | Used for |
| --- | --- | --- | --- |
| `--bg` | `#fcfcfb` | `#111112` | Content ground |
| `--bg-sunken` | `#f6f6f5` | `#0c0c0d` | Sidebar, wells, table heads |
| `--surface` | `#ffffff` | `#161617` | Panels |
| `--text` | `#191918` | `#ececeb` | Body text |
| `--text-muted` | `#6b6b67` | `#8d8d89` | Labels and hints, at least 4.5:1 |
| `--border` | `#e8e8e5` | `#262629` | Hairlines |
| `--primary` | `#191918` | `#ececeb` | The one filled button per screen |
| `--accent` | `#2156d6` | `#2e63db` | Links, focus, form controls, selection |

- The primary action is ink, not colour. The accent only ever means "you can
  act here" or "this is selected".
- Status colours (`--success`, `--warning`, `--danger`, `--info`) report a
  state and do nothing else. A stat's tone is a dot beside its label, not a
  coloured figure.
- Chart series use the eight validated `--series-*` slots, never the accent.
- Code panels on the front page and in the docs are ink in both themes
  (`--code-*`). Console code blocks stay on the sunken surface.

## Type

Geist for everything and Geist Mono for code, data and measurement, loaded in
`index.html`. The console's base size is 14px, tables and navigation 13px. Page
titles are 20px. Headings are sentence case, with no eyebrow labels above them
and no uppercase micro-labels.

## Shape and depth

Radii run 4, 6, 8, 10 and 14px. Panels sit on the page with a hairline and no
shadow. Only floating things (menus, dialogs, toasts, the product shot) cast
one, always with an offset and a soft blur. There are no gradients, glows or
glass.

## Motion

| Element | Motion |
| --- | --- |
| Buttons, chips | Scale to 0.97 on press, 160ms `--ease-out` |
| Menus | Grow from the corner they are pinned to, 150ms |
| Dialogs | Scale from 0.97 and fade, 220ms; the scrim fades in 160ms |
| Toasts | Rise 12px and fade, 360ms |
| Mobile drawer | Slide, 280ms `--ease-drawer` |
| Command palette | None: it is opened from the keyboard many times a day |
| Front page | The hero rises once on load; its collage crossfades between sets every 2.8 s (with a pause control); the engine section pins for one screen of scroll; the statement word ripples under the pointer |
| The films | The stage changes film behind the four slanted stripes both films cut on, 540ms. The play tag lifts under the pointer and is pressed flat; if a film is slow to load, a counting bar takes the place of its length |

Everything that moves has a `prefers-reduced-motion` fallback that keeps the
content visible and drops the movement.

## Components

- **Current page in the sidebar:** a white sheet lifted off the sunken
  sidebar, with a hairline and an ink label.
- **Tabs:** an ink underline grows in under the active tab.
- **Stats:** one framed strip divided by hairlines, not a row of cards.
- **Tables:** a firm rule under the head and hairlines between rows, with
  tabular figures.
- **Proposals from the agent:** a dashed frame for a change that has not
  happened yet. A destructive proposal is framed in red all the way round.

## The front page and sign-in

The front page has its own world, dealt by the taste kit
(`~/.agents/skills/design-taste-frontend`) for a developer tool, and the
sign-in screen's brand side shares it:

- **Palette:** green-black and bone (`--m-*` in `tokens.css`). Dark is
  `#161c1a` with bone ink and a sage accent `#9fc7b8`. Light is the inverse:
  bone `#e3e2da` with green-black ink.
- **Type:** Geist at weight 500 with tight tracking.
- **Buttons:** pills. The secondary pill is tonal, not outlined.
- **Hero:** the triptych. The headline sits on the left, a collage of real
  console pieces in the middle, and one large button on the right with the
  intro's button and a sign-up link under it.
- **Films:** the second screen. The intro, "What is FluxDB?" (0:37), is on
  stage first. When it ends, the stage wipes to "On Call!" (2:32), which waits
  for a press of its own. Neither downloads before it is played. The films'
  ink, paper, yellow and teal (`--film-*`) stay inside their frame. Chapters
  are a time axis in proportion, and the line along it ends in a dot at the
  newest moment, as the charts do. The films (1080p H.264, CRF 30), their
  captions and posters are in `src/assets/film`; the masters stay out of the
  repository. A new cut needs its length and chapter marks in `FILMS` in
  `src/marketing/film.tsx`.
- **Navigation:** a mega-menu bar. On a phone it becomes a full-screen sheet.
- **Rhythm:** sections are separated by space, one screen each at desktop
  sizes.
- **Moments:** two only. The engine section pins while its three steps open,
  and the statement word ripples under the pointer.
- **The one effect:** a still grain ground on one collage piece.
- **Copy:** the main action reads "Try the live demo" in the bar, the hero
  and the close. The copy passes the kit's `copy-lint`; its one warning is
  the exclamation mark in the second film's own title.
