# Site

Landing page and in-browser demo for the Lab Telemetry Gateway. Static Next.js
export; nothing here talks to a backend. The demo board and the `/dashboard`
page (a recreation of the Grafana dashboard) run a TypeScript port of the
simulator's thermal model (`lib/fleet.ts`).

```bash
npm install
npm run dev     # http://localhost:3000
npm run build   # static output in out/
```

To deploy on Vercel, import the repository and set the project's root
directory to `site`.

UI components in `components/block/` come from [ObsidianUI](https://www.obsidianui.dev)
and were adapted for this project.
