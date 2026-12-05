import { useRef, type KeyboardEvent } from "react";
import { Monitor, Moon, Sun } from "lucide-react";
import { useTheme, type ThemePreference } from "../lib/theme";

const OPTIONS: { value: ThemePreference; label: string; Icon: typeof Sun }[] = [
  { value: "light", label: "Light", Icon: Sun },
  { value: "dark", label: "Dark", Icon: Moon },
  { value: "system", label: "Match system", Icon: Monitor },
];

/**
 * Three-state control rather than a switch, so "follow the system" stays a
 * choice the visitor can return to.
 *
 * A segmented control with one thumb that slides to the chosen option. The
 * thumb moves on a CSS transition, which retargets from wherever it is, so a
 * second click mid-slide turns it round instead of restarting the motion.
 * It is a radio group: Tab lands on the chosen option and the arrow keys move
 * the choice, as with any native radio buttons.
 */
export function ThemeToggle({ compact = false }: { compact?: boolean }) {
  const { preference, setPreference } = useTheme();
  const buttons = useRef<(HTMLButtonElement | null)[]>([]);
  const selected = Math.max(
    0,
    OPTIONS.findIndex((option) => option.value === preference),
  );

  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const step =
      event.key === "ArrowRight" || event.key === "ArrowDown"
        ? 1
        : event.key === "ArrowLeft" || event.key === "ArrowUp"
          ? -1
          : 0;
    if (step === 0) return;
    event.preventDefault();
    const next = (selected + step + OPTIONS.length) % OPTIONS.length;
    setPreference(OPTIONS[next].value);
    buttons.current[next]?.focus();
  };

  return (
    <div
      className={`theme-toggle${compact ? " theme-toggle-compact" : ""}`}
      role="radiogroup"
      aria-label="Colour theme"
      onKeyDown={onKeyDown}
      style={{ ["--theme-index" as string]: selected }}
    >
      <span className="theme-toggle-thumb" aria-hidden />
      {OPTIONS.map(({ value, label, Icon }, index) => (
        <button
          key={value}
          ref={(node) => {
            buttons.current[index] = node;
          }}
          type="button"
          role="radio"
          aria-checked={preference === value}
          aria-label={label}
          title={label}
          tabIndex={index === selected ? 0 : -1}
          className={preference === value ? "is-selected" : undefined}
          onClick={() => setPreference(value)}
        >
          <Icon size={compact ? 13 : 14} strokeWidth={1.75} aria-hidden />
        </button>
      ))}
    </div>
  );
}
