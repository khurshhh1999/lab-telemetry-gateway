"use client";

import { useRef, useState } from "react";
import { LineChart, SERIES_COLORS, type Series } from "@/components/line-chart";
import { faultCode, formatAge, KINDS, stateOf } from "@/lib/fleet";
import { FAULT_ACTIONS, useFleet, useTriggeredFaults, WINDOW } from "@/lib/use-fleet";
import { cn } from "@/lib/utils";

const degrees = (v: number) => `${v.toFixed(1)} °C`;
const signedDegrees = (v: number) => {
  const rounded = Math.round(v * 10) / 10 || 0; // no "-0.0"
  return `${rounded > 0 ? "+" : ""}${rounded.toFixed(1)} °C`;
};

/** Gives each device a colour slot on first sight and keeps it until the device leaves the chart. */
function useColorSlots(ids: string[]): Map<string, string> {
  const slots = useRef(new Map<string, number>());
  for (const id of [...slots.current.keys()]) if (!ids.includes(id)) slots.current.delete(id);
  for (const id of ids) {
    if (slots.current.has(id)) continue;
    const taken = new Set(slots.current.values());
    const free = SERIES_COLORS.findIndex((_, i) => !taken.has(i));
    if (free >= 0) slots.current.set(id, free);
  }
  return new Map([...slots.current].map(([id, slot]) => [id, SERIES_COLORS[slot]]));
}

export function Dashboard() {
  const { devices, history, now } = useFleet();
  const [selected, setSelected] = useState("ult-004"); // one of the units with a fault at first paint
  const { trigger, isRecent, notice } = useTriggeredFaults(devices, now);

  // Devices that were out of range at some point in the window, longest-affected first.
  const affected = history
    ? [...history.lastExcursion].filter(([, at]) => now - at < WINDOW).map(([id]) => id).sort()
    : [];
  const colors = useColorSlots(affected);

  if (!devices || !history) return <div className="h-[640px] animate-pulse rounded-2xl border border-border bg-card" />;

  const excursions = devices
    .filter((d) => stateOf(d, now) === "excursion")
    .map((d) => ({ device: d, age: now - d.lastOk }))
    .sort((a, b) => b.age - a.age);
  const silent = devices
    .filter((d) => stateOf(d, now) === "silent")
    .map((d) => ({ device: d, age: now - d.lastSeen }))
    .sort((a, b) => b.age - a.age);
  const byId = new Map(devices.map((d) => [d.id, d]));

  const deviation: Series[] = affected
    .filter((id) => colors.has(id))
    .map((id) => {
      const setpoint = KINDS[byId.get(id)!.kind].setpoint;
      return {
        id,
        label: id,
        color: colors.get(id)!,
        values: history.temps.get(id)!.map((t) => (t === null ? null : t - setpoint)),
      };
    });
  const hidden = affected.length - deviation.length;
  const focus = byId.get(selected) ?? devices[0];
  const limits = KINDS[focus.kind];

  return (
    <div className="grid gap-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <span className="rounded-full border border-border px-3 py-1 font-mono text-[11px] text-muted-foreground">
          simulated data · {formatAge(now)} elapsed · 10× speed
        </span>
        <div className="flex flex-wrap gap-2">
          {FAULT_ACTIONS.map((action) => (
            <button
              key={action.fault}
              type="button"
              onClick={() => {
                // Follow the unit that was just broken in the temperature chart.
                const target = trigger(action.fault);
                if (target) setSelected(target.id);
              }}
              className="rounded-full border border-border bg-muted/60 px-3 py-1.5 text-[13px] transition-colors hover:bg-muted"
            >
              {action.label}
            </button>
          ))}
        </div>
      </div>

      {notice && (
        <p role="status" className="rounded-xl border border-border bg-muted/50 px-4 py-2.5 text-[13px]">
          {notice} <span className="text-muted-foreground">Its temperature is charted below.</span>
        </p>
      )}

      <dl className="grid grid-cols-2 gap-3 md:grid-cols-5">
        <Tile label="Devices reporting" value={devices.length - silent.length} />
        <Tile label="In excursion" value={excursions.length} status={excursions.length ? "bg-warn" : "bg-ok"} />
        <Tile label="Silent" value={silent.length} status={silent.length ? "bg-bad" : "bg-ok"} />
        <Tile label="Oldest excursion" value={excursions.length ? formatAge(excursions[0].age) : "none"} />
        <Tile label="Longest silence" value={silent.length ? formatAge(silent[0].age) : "none"} />
      </dl>

      <div className="grid gap-4 lg:grid-cols-[1.4fr_1fr]">
        <Panel title="Active excursions" note="Age counts from the last in-range reading.">
          <Table
            columns={["Device", "Type", "Temp", "Limits", "Age", "Door", "Fault"]}
            empty="All units in range"
            rows={excursions.slice(0, 8).map(({ device: d, age }) => [
              <Pick key="id" id={d.id} onPick={setSelected} flagged={isRecent(d.id)} />,
              KINDS[d.kind].label,
              degrees(d.temp),
              `${KINDS[d.kind].low} to ${KINDS[d.kind].high}`,
              <Age key="age" seconds={age} serious={age > 120} />,
              d.door ? "open" : "closed",
              faultCode(d, now) || "–",
            ])}
          />
        </Panel>
        <div className="grid content-start gap-4">
          <Panel title="Silent devices" note="A unit without power reports nothing, not a fault.">
            <Table
              columns={["Device", "Silent for", "Last temp"]}
              empty="Every unit is reporting"
              rows={silent.slice(0, 4).map(({ device: d, age }) => [
                <Pick key="id" id={d.id} onPick={setSelected} flagged={isRecent(d.id)} />,
                <Age key="age" seconds={age} serious={age > 60} />,
                degrees(d.lastTemp),
              ])}
            />
          </Panel>
          <Panel title="Recent data gaps">
            <Table
              columns={["Device", "Ended", "Missing"]}
              empty="No closed gaps yet"
              rows={history.gaps.slice(0, 4).map((gap) => [
                <Pick key="id" id={gap.id} onPick={setSelected} />,
                `${formatAge(now - gap.end)} ago`,
                formatAge(gap.end - gap.start),
              ])}
            />
          </Panel>
        </div>
      </div>

      <div className="grid gap-4 lg:grid-cols-[1fr_1.6fr]">
        <Panel title="Devices in excursion">
          <LineChart
            times={history.times}
            now={now}
            span={WINDOW}
            stepped
            zeroBased
            format={(v) => v.toFixed(0)}
            series={[{ id: "count", label: "in excursion", color: SERIES_COLORS[0], values: history.excursions }]}
          />
        </Panel>
        <Panel
          title="Deviation from setpoint"
          note={hidden > 0 ? `Units with an excursion in the window. ${hidden} more not shown.` : "Units with an excursion in the window."}
        >
          <LineChart
            times={history.times}
            now={now}
            span={WINDOW}
            format={signedDegrees}
            series={deviation}
            empty="No excursions in this window"
          />
        </Panel>
      </div>

      <Panel
        title={`Temperature: ${focus.id}`}
        note={`${KINDS[focus.kind].label}. Pick a unit from any table above, or here.`}
        action={
          <select
            value={focus.id}
            onChange={(event) => setSelected(event.target.value)}
            aria-label="Device"
            className="rounded-md border border-border bg-muted/60 px-2 py-1 font-mono text-[12px]"
          >
            {[...devices].sort((a, b) => a.id.localeCompare(b.id)).map((d) => (
              <option key={d.id} value={d.id}>{d.id}</option>
            ))}
          </select>
        }
      >
        <LineChart
          times={history.times}
          now={now}
          span={WINDOW}
          height={220}
          format={degrees}
          limits={[
            { value: limits.high, label: `upper limit ${limits.high} °C` },
            { value: limits.low, label: `lower limit ${limits.low} °C` },
          ]}
          series={[{ id: focus.id, label: focus.id, color: SERIES_COLORS[0], values: history.temps.get(focus.id)! }]}
        />
      </Panel>
    </div>
  );
}

function Tile({ label, value, status }: { label: string; value: number | string; status?: string }) {
  return (
    <div className="rounded-xl border border-border bg-card px-4 py-3.5">
      <dt className="flex items-center gap-2 text-[13px] text-muted-foreground">
        {status && <span aria-hidden className={cn("size-2 rounded-full", status)} />}
        {label}
      </dt>
      <dd className="mt-1 font-mono text-3xl font-medium tabular-nums">{value}</dd>
    </div>
  );
}

function Panel({ title, note, action, children }: {
  title: string; note?: string; action?: React.ReactNode; children: React.ReactNode;
}) {
  return (
    <section className="min-w-0 rounded-xl border border-border bg-card p-4">
      <div className="mb-3 flex items-start justify-between gap-3">
        <div>
          <h2 className="text-[14px] font-medium">{title}</h2>
          {note && <p className="text-[12px] text-muted-foreground">{note}</p>}
        </div>
        {action}
      </div>
      {children}
    </section>
  );
}

function Table({ columns, rows, empty }: { columns: string[]; rows: React.ReactNode[][]; empty: string }) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-[13px]">
        <thead>
          <tr>
            {columns.map((c) => (
              <th key={c} className="whitespace-nowrap px-2 py-1.5 text-left font-normal text-muted-foreground">{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.length === 0 && (
            <tr className="border-t border-border">
              <td colSpan={columns.length} className="px-2 py-2 text-muted-foreground">{empty}</td>
            </tr>
          )}
          {rows.map((row, i) => (
            <tr key={i} className="border-t border-border">
              {row.map((cell, j) => (
                <td key={j} className="whitespace-nowrap px-2 py-1.5 font-mono tabular-nums">{cell}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Pick({ id, onPick, flagged }: { id: string; onPick: (id: string) => void; flagged?: boolean }) {
  return (
    <span className="inline-flex items-center gap-2">
      <button type="button" onClick={() => onPick(id)} className="underline decoration-border underline-offset-4 hover:decoration-foreground">
        {id}
      </button>
      {flagged && <span className="rounded-full bg-foreground px-1.5 py-px font-sans text-[10px] font-medium text-background">you</span>}
    </span>
  );
}

function Age({ seconds, serious }: { seconds: number; serious: boolean }) {
  return (
    <span className="inline-flex items-center gap-2">
      <span aria-hidden className={cn("size-2 rounded-full", serious ? "bg-bad" : "bg-warn")} />
      {formatAge(seconds)}
    </span>
  );
}
