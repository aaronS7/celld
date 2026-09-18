# Hostname deployment comparison and implementation reports

Source comparison: denoland/celld main `12d5b6333fe52717325addcfe1e99e9fd4f77bcd` to aaronS7/celld `9e4d0dece92822779abde37d7885f6f2a58d5dcf`.

Run from this directory:

```sh
python3 build_report.py
bun server.ts
```

The default port is 5173. Set `REPORT_PORT` to an available port from 5000 through 9000 to override it. Only the report's public files are served. The page works without third-party assets, supports printing, and includes interactive architecture views, an illustrative rollout, a capacity-cost calculator, and a searchable list of all changed files.

`public/evidence.json` records the baseline review at the pinned commit above. The comparison page reads this file in the browser and the generator embeds it for offline reading and printing. Keep baseline evidence separate from subsequent implementation results.

The `/implementation` page documents the follow-on multi-app fleet implementation, its architecture, functionality tradeoffs, validation, and regression log. It is maintained in `public/implementation.html`; running the comparison generator does not overwrite it.

The report is running as a transient user systemd service, so it stays available after the terminal session:

- URL: https://ajs-celld-0-5.exe.xyz:5173/
- Status: systemctl --user status celld-hostname-review
- Stop: systemctl --user stop celld-hostname-review

The documented exe.dev alternate-port proxy retains VM-access authentication. This service is transient and must be recreated after a VM reboot.

Runtime tests used the installed Rust 1.97.1 toolchain and the existing build cache:

    CARGO_TARGET_DIR=/tmp/celld-domains-target CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 cargo +1.97.1 test --locked -p celld --test hostname_routing
    CARGO_TARGET_DIR=/tmp/celld-domains-target CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 cargo +1.97.1 test --locked -p celld --lib ingress::tests

The logic tests passed on the default Rust 1.94.1 toolchain. See public/evidence.json for precise scope and results.

Implementation validation used Rust 1.97.1 with one compiler job to avoid memory pressure:

```sh
CARGO_BUILD_JOBS=1 cargo +1.97.1 test --locked -p celld-logic
CARGO_BUILD_JOBS=1 cargo +1.97.1 test --locked -p celld --lib --test hostname_routing
```

Four core tests and two runtime/ingress unit tests passed. The integration executable covers four scenarios in one test and passed in 105.80 seconds on two local nodes, including queue and cron lifecycles. Runtime unit checks additionally cover cron-only handlers, metadata retention, and avoiding scheduler allocation for HTTP-only legacy apps. Container execution and real machine-failure recovery remain unqualified.
