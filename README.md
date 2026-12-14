# opencode-boxes

An [OpenCode](https://opencode.ai) plugin for running agent work on a fleet of worker boxes.

Agents get a `boxes` tool namespace to:

- **pick or claim a box** for a job (`boxes.pick`, `boxes.claim`), with exclusive or read-only leases, heartbeats and automatic expiry, and a wait queue when every box is busy;
- **release** it when done (`boxes.release`);
- **see the fleet**: online/stale boxes, load per core, free RAM, active tasks and their age (`boxes.list`);
- track **checked-out repos and commits** per box, and garbage-collect stale worktrees.

State lives in SQLite. The master box (the OpenCode server itself) is never handed out for work. A Rune desktop panel (`rune/`) shows the fleet live.

The lease rules are specified in [docs/leases.md](docs/leases.md) and checked by a Tear model test in [mbt/fleet.tear.ts](mbt/fleet.tear.ts).

## Install

Add the plugin to your OpenCode config (`opencode.jsonc`):

```jsonc
{
  "plugins": ["/path/to/opencode-boxes"]
}
```

Workers are the machines paired with your OpenCode server (`opencode machine add …`); work runs on them through machine paths such as `tools.shell({ workdir: "worker-1:~" })`.

## Tests

```sh
bun test server/
```

## License

MIT
