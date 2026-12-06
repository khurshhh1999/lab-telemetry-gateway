"use client";

import { useCallback, useEffect, useReducer, useRef, useState } from "react";
import { createFleet, faultNotice, inject, step, type Device, type FaultName } from "@/lib/fleet";

const DT_S = 1;
const STEPS_PER_FRAME = 2; // at 5 frames a second this is 10x real time
const SILENT_AFTER_S = 10;

/** Samples kept per series: ten simulated minutes. */
export const WINDOW = 600;

export type Gap = { id: string; start: number; end: number };

export type FleetHistory = {
  times: number[];
  excursions: number[];
  /** Reported temperature per device; null while the device is silent. */
  temps: Map<string, (number | null)[]>;
  /** When each device last reported an out-of-range temperature. */
  lastExcursion: Map<string, number>;
  /** Closed reporting gaps, newest first. */
  gaps: Gap[];
};

// A few faults already in progress, so the first paint has something to show.
const SEEDED: [number, FaultName][] = [
  [3, "compressor_fail"],
  [71, "door_ajar"],
  [118, "sensor_dropout"],
  [164, "heater_fail"],
  [190, "power_loss"],
];

function push<T>(series: T[], value: T) {
  series.push(value);
  if (series.length > WINDOW) series.shift();
}

function tick(devices: Device[], history: FleetHistory, now: number) {
  let excursions = 0;
  for (const d of devices) {
    const seenBefore = d.lastSeen;
    step(d, now, DT_S);
    const reported = d.lastSeen === now;
    if (reported && now - seenBefore > SILENT_AFTER_S) {
      history.gaps.unshift({ id: d.id, start: seenBefore, end: now });
      history.gaps.length = Math.min(history.gaps.length, 50);
    }
    if (reported && !d.inRange) history.lastExcursion.set(d.id, now);
    if (!d.inRange) excursions++;
    push(history.temps.get(d.id)!, reported ? d.temp : null);
  }
  push(history.times, now);
  push(history.excursions, excursions);
}

export function useFleet() {
  const state = useRef<{ devices: Device[]; history: FleetHistory } | null>(null);
  const clock = useRef(0);
  const [, redraw] = useReducer((n: number) => n + 1, 0);

  useEffect(() => {
    const devices = createFleet();
    const history: FleetHistory = {
      times: [],
      excursions: [],
      temps: new Map(devices.map((d) => [d.id, []])),
      lastExcursion: new Map(),
      gaps: [],
    };
    // Run a full window before the first paint so the charts start with history in them.
    for (let i = 0; i < WINDOW; i++) {
      if (i === WINDOW - 100) for (const [index, fault] of SEEDED) inject(devices[index], clock.current, fault);
      tick(devices, history, (clock.current += DT_S));
    }
    state.current = { devices, history };
    redraw();
    const timer = setInterval(() => {
      for (let i = 0; i < STEPS_PER_FRAME; i++) tick(devices, history, (clock.current += DT_S));
      redraw();
    }, 200);
    return () => clearInterval(timer);
  }, []);

  return { devices: state.current?.devices ?? null, history: state.current?.history ?? null, now: clock.current };
}

const HIGHLIGHT_MS = 25_000; // long enough for the slowest fault to become visible at 10x speed

/**
 * Faults the visitor triggered, so the UI can point at the affected unit: `trigger` breaks a
 * device (a random healthy one unless given), `isRecent` says whether to highlight an id, and
 * `notice` describes the latest one.
 */
export function useTriggeredFaults(devices: Device[] | null, now: number) {
  const [recent, setRecent] = useState<{ id: string; until: number }[]>([]);
  const [notice, setNotice] = useState<string | null>(null);

  const trigger = useCallback(
    (fault?: FaultName, device?: Device): Device | null => {
      if (!devices) return null;
      const healthy = devices.filter((d) => !d.fault);
      const target = device ?? healthy[Math.floor(Math.random() * healthy.length)];
      if (!target || target.fault) return null;
      const started = inject(target, now, fault, true);
      const until = Date.now() + HIGHLIGHT_MS;
      setRecent((list) => [...list.filter((r) => r.until > Date.now()), { id: target.id, until }]);
      setNotice(faultNotice(started, target.id));
      return target;
    },
    [devices, now],
  );

  // The fleet re-renders several times a second, so expiry needs no timer of its own.
  const live = recent.filter((r) => r.until > Date.now());
  const isRecent = (id: string) => live.some((r) => r.id === id);
  return { trigger, isRecent, notice: live.length ? notice : null };
}

export const FAULT_ACTIONS: { label: string; fault: FaultName }[] = [
  { label: "Fail a compressor", fault: "compressor_fail" },
  { label: "Leave a door open", fault: "door_ajar" },
  { label: "Cut power", fault: "power_loss" },
];
