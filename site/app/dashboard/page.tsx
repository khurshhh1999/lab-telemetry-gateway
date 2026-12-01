import type { Metadata } from "next";
import Link from "next/link";
import { Dashboard } from "@/components/dashboard";

export const metadata: Metadata = {
  title: "Fleet dashboard · Lab Telemetry Gateway",
  description: "A browser recreation of the Grafana fleet dashboard, running on simulated data.",
};

const REPO = "https://github.com/khurshhh1999/lab-telemetry-gateway";

export default function DashboardPage() {
  return (
    <div className="mx-auto max-w-7xl px-5 sm:px-8">
      <header className="flex items-center justify-between py-6">
        <Link href="/" className="flex items-center gap-2.5 text-[15px] font-medium tracking-tight">
          <span aria-hidden className="size-2.5 rounded-full bg-ok" />
          Lab Telemetry Gateway
        </Link>
        <nav className="flex items-center gap-6 text-sm text-muted-foreground">
          <Link className="hover:text-foreground" href="/">Overview</Link>
          <a className="hover:text-foreground" href={REPO}>GitHub</a>
        </nav>
      </header>

      <div className="pb-6 pt-4">
        <h1 className="text-3xl font-medium tracking-tight">Fleet dashboard</h1>
        <p className="mt-2 max-w-[72ch] text-muted-foreground">
          A recreation of the Grafana dashboard that ships with the project, fed by a simulated fleet running in your
          browser. The real one reads the same views from ClickHouse; run the stack locally to see it.
        </p>
      </div>

      <Dashboard />

      <footer className="mt-10 flex justify-end border-t border-border py-8 text-sm text-muted-foreground">
        <a className="hover:text-foreground" href={REPO}>github.com/khurshhh1999/lab-telemetry-gateway</a>
      </footer>
    </div>
  );
}
