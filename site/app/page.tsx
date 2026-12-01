import Link from "next/link";
import { DiscoverButton } from "@/components/block/discover-button";
import { FleetBoard } from "@/components/fleet-board";
import { UnitHistory } from "@/components/unit-history";

const REPO = "https://github.com/khurshhh1999/lab-telemetry-gateway";

const PIPELINE = [
  ["Devices", "POST JSON readings: temperature, door state, fault code"],
  ["Gateway", "Validates, timestamps and traces. Spools to disk if Kafka is away"],
  ["Kafka", "Durable transport, partitioned by device"],
  ["ClickHouse", "Columnar storage; replayed duplicates collapse on merge"],
  ["Grafana", "Excursion age, data gaps and pipeline health"],
];

const FEATURES = [
  ["Outages do not lose readings", "When the broker is unreachable the gateway keeps accepting data and writes it to a disk spool. When Kafka returns, the backlog is replayed in order with its original timestamps."],
  ["Silence is a signal", "A freezer that loses power does not send a fault code. It sends nothing. Gaps are tracked per device and shown next to excursions instead of hiding behind a missing alert."],
  ["Traces worth keeping", "A tail sampler stores every trace tied to a fault, excursion or gap, along with the lead-up and the recovery, and only a baseline share of healthy traffic."],
];

export default function Page() {
  return (
    <div className="mx-auto max-w-6xl px-5 sm:px-8">
      <header className="flex items-center justify-between py-6">
        <a href="#" className="flex items-center gap-2.5 text-[15px] font-medium tracking-tight">
          <span aria-hidden className="size-2.5 rounded-full bg-ok" />
          Lab Telemetry Gateway
        </a>
        <nav className="flex items-center gap-6 text-sm text-muted-foreground">
          <a className="hidden hover:text-foreground sm:inline" href="#demo">Demo</a>
          <Link className="hover:text-foreground" href="/dashboard">Dashboard</Link>
          <a className="hidden hover:text-foreground sm:inline" href="#how">How it works</a>
          <a className="hidden hover:text-foreground sm:inline" href="#run">Run it</a>
          <a className="hover:text-foreground" href={REPO}>GitHub</a>
        </nav>
      </header>

      <section className="pb-16 pt-14 sm:pt-20">
        <h1 className="max-w-[15ch] text-4xl font-medium leading-[1.05] tracking-[-0.03em] sm:text-6xl">
          Know which freezer is warm, <span className="text-muted-foreground">and for how long.</span>
        </h1>
        <p className="mt-6 max-w-[58ch] text-lg leading-relaxed text-muted-foreground">
          An open-source monitoring pipeline for lab freezers, refrigerators and incubators. Readings flow through Kafka
          into ClickHouse; Grafana shows how long each unit has been out of range and which ones have stopped reporting.
        </p>
        <div className="mt-9 flex flex-wrap items-center gap-5">
          <DiscoverButton label="View dashboard" href="/dashboard/" />
          <a href={REPO} className="inline-flex items-center gap-2 text-sm text-muted-foreground hover:text-foreground">
            <GitHubMark />
            View source
          </a>
        </div>
      </section>

      <Section id="demo" title="A fleet of 200 units, live in your browser">
        <p className="mb-6 max-w-[68ch] text-muted-foreground">
          The same thermal model and fault set as the project&apos;s simulator, running client-side at ten times real
          speed. Break something, then watch its excursion age.
        </p>
        <FleetBoard />
        <p className="mt-5 text-sm text-muted-foreground">
          <Link href="/dashboard" className="text-foreground underline decoration-border underline-offset-4 hover:decoration-foreground">
            Open the full dashboard
          </Link>{" "}
          for excursion history, per-unit temperature and data gaps.
        </p>
      </Section>

      <Section id="history" title="Sixty days at a glance">
        <p className="mb-8 max-w-[68ch] text-muted-foreground">
          Per-unit time in range is the number an auditor asks for. Every bar is a day; hover one to see what happened.
        </p>
        <UnitHistory />
      </Section>

      <Section id="how" title="How it works">
        <p className="mb-6 max-w-[68ch] text-muted-foreground">
          Five small services and three pieces of well-understood infrastructure, started from one compose file.
        </p>
        <ol className="grid gap-px overflow-hidden rounded-2xl border border-border bg-border sm:grid-cols-5">
          {PIPELINE.map(([name, text], i) => (
            <li key={name} className="bg-card p-4">
              <span className="font-mono text-[11px] text-muted-foreground">0{i + 1}</span>
              <h3 className="mt-1 font-medium">{name}</h3>
              <p className="mt-1 text-[13px] leading-snug text-muted-foreground">{text}</p>
            </li>
          ))}
        </ol>
        <div className="mt-10 grid gap-8 md:grid-cols-3">
          {FEATURES.map(([name, text]) => (
            <div key={name}>
              <h3 className="font-medium">{name}</h3>
              <p className="mt-2 text-[15px] leading-relaxed text-muted-foreground">{text}</p>
            </div>
          ))}
        </div>
      </Section>

      <Section id="run" title="Run it locally">
        <p className="mb-6 max-w-[68ch] text-muted-foreground">
          You need Docker. The stack starts with a simulated fleet, so the dashboards have something to show.
        </p>
        <pre className="overflow-x-auto rounded-2xl border border-border bg-card p-5 font-mono text-[13px] leading-7">
          <code>{`git clone ${REPO}.git
cd lab-telemetry-gateway
docker compose up -d --build     # Grafana on http://localhost:3000

make bench-throughput            # load, outage and trace-sampling
make bench-outage                # benchmarks that verify their own
make bench-traces                # results against ClickHouse`}</code>
        </pre>
      </Section>

      <footer className="flex justify-end border-t border-border py-8 text-sm text-muted-foreground">
        <a className="hover:text-foreground" href={REPO}>github.com/khurshhh1999/lab-telemetry-gateway</a>
      </footer>
    </div>
  );
}

function GitHubMark() {
  return (
    <svg aria-hidden viewBox="0 0 16 16" className="size-[18px] fill-current">
      <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
    </svg>
  );
}

function Section({ id, title, children }: { id: string; title: string; children: React.ReactNode }) {
  return (
    <section id={id} className="scroll-mt-6 border-t border-border py-14">
      <h2 className="mb-3 text-2xl font-medium tracking-tight">{title}</h2>
      {children}
    </section>
  );
}
