# Scheduled trading profiles

> **Riferimento operativo importante:** parametri, cron, contratto dati e
> benchmark ufficiali di `development` e `challenger` sono descritti in
> [Scheduled trading operations — Canonical scheduled benchmarks](../../docs/scheduled-trading-operations.md#canonical-scheduled-benchmarks).
> Consultare e rigenerare quei benchmark ogni volta che cambia un file di
> configurazione in questa directory.

The repository contains versioned strategy parameters and profile templates.
Machine-specific profiles and account credentials are installed outside Git:

```text
~/.config/backtrader/
├── scheduled/{live,mirror,challenger,development}.env
└── accounts/{live,mirror,challenger,development}.env
```

Runtime logs and locks are written below `~/.local/state/backtrader/`.

Run validation without placing orders:

```bash
scripts/scheduled-job.sh --check development entry
scripts/scheduled-job.sh --dry-run development entry
```

Run the full-history canonical benchmark with the exact versioned parameters
of a scheduled profile (it does not require broker credentials):

```bash
scripts/run-scheduled-benchmark.sh development
```

Use `--dry-run` first to print the resolved command. The supported canonical
profiles are `development` and `challenger`; the output ID is always
`scheduled_benchmark`.

The public interface is always `PROFILE PHASE`; strategy names do not appear in
cron. Supported phases are `entry`, `exit`, and `exit-fallback`.

## OvernightAH data lifecycle

Scheduled entries use the prior completed exchange session for stock selection
and the decision-day opening price for the overnight cooldown. They use
`yahoo_adj` for signal generation and set `REFRESH_MARKET_DATA=0`; a separate
post-close job runs `scripts/refresh-scheduled-daily-data.sh` once per weekday.
The Alpaca trading calendar is refreshed separately once per month by
`scripts/refresh-alpaca-calendar-cache.sh`; it never downloads Yahoo symbols.
The entry handler loads through `DATA_CUTOFF` (default: today). Today's
incomplete daily bar is used only for its opening price in the cooldown; stock
selection remains tied to the exact previous market session. A symbol missing
either required cooldown date is excluded from that calculation. If no symbol
has both dates, entry is not submitted and the decision records the reason.

Immediately before a run, `scripts/snapshot-scheduled-data.sh` freezes its
point-in-time inputs under
`~/.local/state/backtrader/market-data-snapshots/<profile>/<date>/`. Historical comparison
replay starts from this snapshot and does not refresh market data. The optional
`REPLAY_REFRESH_MARKET_DATA=1` and `REFRESH_MARKET_DATA=1` switches exist only
for explicit diagnostics, not normal scheduling.

Adjusted prices are intentional: live signal evaluation and replay must see the
same dividend/split-continuous series. Alpaca prices are used for execution and
fills, not as a second signal dataset.

Operational closure recovery (`--settle-only`) and manual recovery of missing
Backtest days use current shared inputs without requiring snapshots. Configure
`BT_MARKET_CALENDAR_CACHE` for one calendar source shared by all processes.
