"use client";

import { useState } from "react";
import { cn } from "@/lib/utils";
import { formatAge, KINDS, stateOf, type Device, type DeviceState } from "@/lib/fleet";
import { FAULT_ACTIONS, useFleet, useTriggeredFaults } from "@/lib/use-fleet";

const ESCALATE_AFTER_S = 120;

const CELL: Record<DeviceState, string> = {
  ok: "bg-ok/45",
  door: "bg-ok",
  excursion: "bg-warn",
  silent: "bg-silent",
};

export function FleetBoard() {
  const { devices, now } = useFleet();
  const [hovered, setHovered] = useState<string | null>(null);
  const { trigger, isRecent, notice } = useTriggeredFaults(devices, now);

  if (!devices) return <div className="h-[420px] animate-pulse rounded-2xl border border-border bg-card" />;

  const excursions = devices
    .filter((d) => stateOf(d, now) === "excursion")
    .map((d) => ({ device: d, age: now - d.lastOk }))
    .sort((a, b) => b.age - a.age);
  const gaps = devices
    .filter((d) => stateOf(d, now) === "silent")
    .map((d) => ({ device: d, age: now - d.lastSeen }))
    .sort((a, b) => b.age - a.age);
  const focus = hovered ? devices.find((d) => d.id === hovered) : undefined;

  return (
    <div className="rounded-2xl border border-border bg-card p-4 sm:p-5">
      <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
        <span className="rounded-full border border-border px-3 py-1 font-mono text-[11px] text-muted-foreground">
          simulated data · {formatAge(now)} elapsed
        </span>
        <div className="flex flex-wrap gap-2">
          {FAULT_ACTIONS.map((action) => (
            <button
              key={action.fault}
              type="button"
              onClick={() => trigger(action.fault)}
              className="rounded-full border border-border bg-muted/60 px-3 py-1.5 text-[13px] transition-colors hover:bg-muted"
            >
              {action.label}
            </button>
          ))}
        </div>
      </div>

      <dl className="mb-4 grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Stat label="reporting" value={devices.length - gaps.length} />
        <Stat label="in excursion" value={excursions.length} tone={excursions.length ? "text-warn" : undefined} />
        <Stat label="silent" value={gaps.length} tone={gaps.length ? "text-bad" : undefined} />
        <Stat label="oldest excursion" value={excursions.length ? formatAge(excursions[0].age) : "none"} />
      </dl>

      <div className="grid gap-4 lg:grid-cols-[1.15fr_1fr]">
        <div>
          <div className="grid grid-cols-[repeat(20,minmax(0,1fr))] gap-1" onMouseLeave={() => setHovered(null)}>
            {devices.map((d) => {
              const state = stateOf(d, now);
              const escalated = state === "excursion" && now - d.lastOk > ESCALATE_AFTER_S;
              return (
                <button
                  key={d.id}
                  type="button"
                  aria-label={`${d.id}: ${state}`}
                  onMouseEnter={() => setHovered(d.id)}
                  onFocus={() => setHovered(d.id)}
                  onClick={() => trigger(undefined, d)}
                  className={cn(
                    "aspect-square rounded-[3px] outline-offset-1 transition-[background-color,transform] duration-300 hover:outline hover:outline-foreground focus-visible:outline focus-visible:outline-foreground",
                    escalated ? "bg-bad" : CELL[state],
                    isRecent(d.id) && "z-10 scale-150 outline outline-2 outline-foreground",
                  )}
                />
              );
            })}
          </div>
          <div className="mt-3 flex flex-wrap gap-x-4 gap-y-1 text-[12px] text-muted-foreground">
            <Legend swatch="bg-ok/45" label="in range" />
            <Legend swatch="bg-ok" label="door open" />
            <Legend swatch="bg-warn" label="excursion" />
            <Legend swatch="bg-bad" label="excursion over 2 min" />
            <Legend swatch="bg-silent" label="not reporting" />
          </div>
          <p className="mt-3 min-h-5 font-mono text-[12px] text-muted-foreground">
            {focus ? describe(focus, now) : (notice ?? "Hover a unit for its reading. Click one to break it.")}
          </p>
        </div>

        <div className="grid content-start gap-3">
          <Panel title="Active excursions" columns={["Unit", "Temp", "Limits", "Age"]} empty="All units in range">
            {excursions.slice(0, 6).map(({ device, age }) => (
              <tr key={device.id} className="border-t border-border">
                <Cell>{device.id}</Cell>
                <Cell>{device.temp.toFixed(1)} °C</Cell>
                <Cell>{KINDS[device.kind].low} to {KINDS[device.kind].high}</Cell>
                <Cell className={age > ESCALATE_AFTER_S ? "text-bad" : "text-warn"}>{formatAge(age)}</Cell>
              </tr>
            ))}
          </Panel>
          <Panel title="Data gaps" columns={["Unit", "Last temp", "Silent for"]} empty="Every unit is reporting">
            {gaps.slice(0, 6).map(({ device, age }) => (
              <tr key={device.id} className="border-t border-border">
                <Cell>{device.id}</Cell>
                <Cell>{device.lastTemp.toFixed(1)} °C</Cell>
                <Cell className={age > 60 ? "text-bad" : "text-warn"}>{formatAge(age)}</Cell>
              </tr>
            ))}
          </Panel>
        </div>
      </div>
    </div>
  );
}

function describe(d: Device, now: number): string {
  const { low, high } = KINDS[d.kind];
  const state = stateOf(d, now);
  const status =
    state === "silent" ? `silent for ${formatAge(now - d.lastSeen)}`
    : state === "excursion" ? `out of range for ${formatAge(now - d.lastOk)}`
    : state === "door" ? "in range, door open"
    : "in range";
  return `${d.id}  ${d.lastTemp.toFixed(1)} °C  (limits ${low} to ${high})  ${status}`;
}

function Stat({ label, value, tone }: { label: string; value: number | string; tone?: string }) {
  return (
    <div className="rounded-xl bg-muted/50 px-3.5 py-3">
      <dd className={cn("font-mono text-2xl font-medium tabular-nums", tone)}>{value}</dd>
      <dt className="text-[13px] text-muted-foreground">{label}</dt>
    </div>
  );
}

function Legend({ swatch, label }: { swatch: string; label: string }) {
  return (
    <span className="inline-flex items-center gap-1.5">
      <span aria-hidden className={cn("size-2.5 rounded-[2px]", swatch)} />
      {label}
    </span>
  );
}

function Panel({ title, columns, empty, children }: {
  title: string; columns: string[]; empty: string; children: React.ReactNode[];
}) {
  return (
    <div className="rounded-xl bg-muted/50 p-3">
      <h3 className="mb-1.5 px-1.5 text-[13px] font-medium">{title}</h3>
      <table className="w-full text-[13px]">
        <thead>
          <tr>
            {columns.map((c) => (
              <th key={c} className="px-1.5 py-1 text-left font-normal text-muted-foreground">{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {children.length ? children : (
            <tr className="border-t border-border">
              <td colSpan={columns.length} className="px-1.5 py-1.5 text-muted-foreground">{empty}</td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}

function Cell({ children, className }: { children: React.ReactNode; className?: string }) {
  return <td className={cn("px-1.5 py-1.5 font-mono tabular-nums", className)}>{children}</td>;
}
