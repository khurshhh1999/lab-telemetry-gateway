"use client";

import { useEffect, useRef, useState } from "react";
import { formatAge } from "@/lib/fleet";

export type Series = { id: string; label: string; color: string; values: (number | null)[] };

// Categorical slots, assigned in this order and never recycled while a series is on screen.
export const SERIES_COLORS = ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#0ca30c"];

const MARGIN = { top: 10, right: 14, bottom: 24, left: 64 };

function niceTicks(min: number, max: number, target = 4): number[] {
  const span = max - min || 1;
  const raw = span / target;
  const magnitude = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((m) => m * magnitude).find((s) => s >= raw) ?? raw;
  const ticks: number[] = [];
  for (let v = Math.ceil(min / step) * step; v <= max + step * 1e-6; v += step) ticks.push(+v.toFixed(6));
  return ticks;
}

type Props = {
  times: number[];
  series: Series[];
  now: number;
  /** Seconds of history on the x axis. */
  span: number;
  format: (value: number) => string;
  height?: number;
  stepped?: boolean;
  /** Horizontal reference lines, e.g. temperature limits. */
  limits?: { value: number; label: string }[];
  /** Keep zero on the axis (counts). */
  zeroBased?: boolean;
  empty?: string;
};

export function LineChart({
  times, series, now, span, format, height = 200, stepped, limits = [], zeroBased, empty = "No data in this window",
}: Props) {
  const box = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const [hover, setHover] = useState<number | null>(null);

  useEffect(() => {
    if (!box.current) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(box.current);
    return () => observer.disconnect();
  }, []);

  const values = series.flatMap((s) => s.values.filter((v): v is number => v !== null));
  const innerW = Math.max(width - MARGIN.left - MARGIN.right, 10);
  const innerH = height - MARGIN.top - MARGIN.bottom;

  let lo = Math.min(...values, ...limits.map((l) => l.value));
  let hi = Math.max(...values, ...limits.map((l) => l.value));
  if (zeroBased) lo = Math.min(lo, 0);
  if (!values.length) [lo, hi] = [0, 1];
  const pad = (hi - lo || 1) * 0.08;
  lo = zeroBased && lo === 0 ? 0 : lo - pad;
  hi += pad;

  const x = (t: number) => MARGIN.left + ((t - (now - span)) / span) * innerW;
  const y = (v: number) => MARGIN.top + (1 - (v - lo) / (hi - lo)) * innerH;

  const path = (points: (number | null)[]) => {
    let d = "";
    let pen = false;
    points.forEach((v, i) => {
      if (v === null || times[i] < now - span) {
        pen = false;
        return;
      }
      const px = x(times[i]).toFixed(1);
      const py = y(v).toFixed(1);
      d += pen ? (stepped ? `H${px}V${py}` : `L${px},${py}`) : `M${px},${py}`;
      pen = true;
    });
    return d;
  };

  const onMove = (event: React.PointerEvent<SVGSVGElement>) => {
    const rect = event.currentTarget.getBoundingClientRect();
    const t = now - span + ((event.clientX - rect.left - MARGIN.left) / innerW) * span;
    let nearest = 0;
    for (let i = 1; i < times.length; i++) if (Math.abs(times[i] - t) < Math.abs(times[nearest] - t)) nearest = i;
    setHover(times.length ? nearest : null);
  };

  const xTicks: number[] = [];
  for (let ago = 0; ago <= span; ago += 120) xTicks.push(ago);
  const hoverX = hover !== null && times[hover] >= now - span ? x(times[hover]) : null;

  return (
    <div ref={box} className="relative">
      <svg
        width="100%"
        height={height}
        role="img"
        aria-label={series.map((s) => s.label).join(", ")}
        onPointerMove={onMove}
        onPointerLeave={() => setHover(null)}
      >
        {niceTicks(lo, hi).map((tick) => (
          <g key={tick}>
            <line x1={MARGIN.left} x2={MARGIN.left + innerW} y1={y(tick)} y2={y(tick)} stroke="#2c2c2a" />
            <text x={MARGIN.left - 8} y={y(tick)} dy="0.32em" textAnchor="end" className="fill-muted-foreground text-[11px] tabular-nums">
              {format(tick)}
            </text>
          </g>
        ))}
        {xTicks.map((ago) => (
          <text key={ago} x={x(now - ago)} y={height - 6} textAnchor={ago === 0 ? "end" : "middle"} className="fill-muted-foreground text-[11px] tabular-nums">
            {ago === 0 ? "now" : `-${ago / 60}m`}
          </text>
        ))}
        {limits.map((limit) => (
          <g key={limit.label}>
            <line x1={MARGIN.left} x2={MARGIN.left + innerW} y1={y(limit.value)} y2={y(limit.value)} stroke="#898781" strokeDasharray="4 4" />
            <text x={MARGIN.left + innerW} y={y(limit.value) - 5} textAnchor="end" className="fill-muted-foreground text-[11px]">
              {limit.label}
            </text>
          </g>
        ))}
        {series.map((s) => (
          <path key={s.id} d={path(s.values)} fill="none" stroke={s.color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
        ))}
        {hoverX !== null && (
          <g pointerEvents="none">
            <line x1={hoverX} x2={hoverX} y1={MARGIN.top} y2={MARGIN.top + innerH} stroke="#898781" />
            {series.map((s) => {
              const v = s.values[hover!];
              return v === null || v === undefined ? null : (
                <circle key={s.id} cx={hoverX} cy={y(v)} r={4} fill={s.color} stroke="#171717" strokeWidth={2} />
              );
            })}
          </g>
        )}
      </svg>

      {!values.length && (
        <p className="pointer-events-none absolute inset-0 grid place-items-center text-[13px] text-muted-foreground">{empty}</p>
      )}

      {hoverX !== null && (
        <div
          className="pointer-events-none absolute top-2 z-10 w-max rounded-lg border border-border bg-popover px-2.5 py-2 text-[12px] shadow-lg"
          style={hoverX > width / 2 ? { right: width - hoverX + 12 } : { left: hoverX + 12 }}
        >
          <div className="mb-1 text-muted-foreground">
            {now - times[hover!] < 1 ? "now" : `${formatAge(now - times[hover!])} ago`}
          </div>
          {series.map((s) => {
            const v = s.values[hover!];
            return (
              <div key={s.id} className="flex items-center gap-2">
                <span aria-hidden className="h-0.5 w-3 rounded-full" style={{ background: s.color }} />
                <span className="font-mono font-medium tabular-nums">{v === null || v === undefined ? "no data" : format(v)}</span>
                <span className="text-muted-foreground">{s.label}</span>
              </div>
            );
          })}
        </div>
      )}

      {series.length > 1 && (
        <ul className="mt-1 flex flex-wrap gap-x-4 gap-y-1 pl-[64px] text-[12px] text-muted-foreground">
          {series.map((s) => (
            <li key={s.id} className="inline-flex items-center gap-1.5">
              <span aria-hidden className="h-0.5 w-3 rounded-full" style={{ background: s.color }} />
              {s.label}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
