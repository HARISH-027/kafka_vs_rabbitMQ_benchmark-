import { expect, test, vi } from "vitest";
import { clock, follow, pause, setRange } from "./clock";

vi.stubGlobal("requestAnimationFrame", () => 1);
vi.stubGlobal("cancelAnimationFrame", () => undefined);

test("following moves smoothly and never passes the newest reading", () => {
  expect(follow(10.1, 10.5)).toBe(10.1);
  expect(follow(10.6, 10.5)).toBe(10.5);
  expect(follow(0, 40)).toBeCloseTo(39.3);
});

test("a run in progress is followed until someone takes over", () => {
  setRange(-10, 5, 5);
  expect(clock.get().live).toBe(true);
  pause();
  setRange(-10, 6, 6);
  expect(clock.get().live).toBe(false);
});

test("a finished run stops being live", () => {
  setRange(-10, 30, null);
  expect(clock.get()).toMatchObject({ live: false, head: null });
});
