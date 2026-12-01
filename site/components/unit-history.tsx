"use client";

import { fillStatusDays, StatusBars, toIsoDate, useStatusToday, type StatusDay } from "@/components/block/status-bars";

const DAY_MS = 86_400_000;

// Illustrative histories: [days ago, minutes out of range, minutes with the door open, what happened].
const UNITS: { label: string; events: [number, number, number, string][] }[] = [
  { label: "ult-014 · ULT freezer, room 2.14", events: [[41, 0, 18, "Door held open during inventory"], [12, 96, 0, "Compressor fault E21"]] },
  { label: "inc-007 · CO2 incubator, cell culture", events: [[55, 0, 9, "Door open"], [23, 14, 0, "Heater fault E31"], [22, 0, 6, "Door open"]] },
  { label: "ref-021 · Refrigerator, reagent store", events: [[33, 240, 0, "Power loss, no data for 4 h"], [3, 0, 12, "Door open during restock"]] },
  { label: "frz-032 · Freezer, sample archive", events: [] },
];

export function UnitHistory() {
  const today = useStatusToday();
  return (
    <div className="grid gap-x-10 gap-y-7 md:grid-cols-2">
      {UNITS.map((unit) => {
        const now = today ? Date.parse(today) : 0;
        const entries: StatusDay[] = unit.events.map(([ago, down, degraded, title]) => ({
          date: toIsoDate(now - ago * DAY_MS),
          downtime: down || undefined,
          degraded: degraded || undefined,
          incidents: [{ title, minutes: down || degraded, status: down ? "down" : "degraded" }],
        }));
        const days = today ? fillStatusDays(toIsoDate(now - 59 * DAY_MS), today, entries) : [];
        return <StatusBars key={unit.label} label={unit.label} days={days} maxDays={60} loading={!today} />;
      })}
    </div>
  );
}
