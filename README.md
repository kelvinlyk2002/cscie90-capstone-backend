# Hyperliquid wallet history, continuously indexed

A long-running ETL on one persistent box follows Hyperliquid's official node archive
(`s3://hl-mainnet-node-data`, requester pays) and publishes every source hour as one
wallet-sorted Parquet file in a private S3 lake. Each file holds that hour's **transactions**:
executed trades from `node_fills_by_block` and every other balance change from
`misc_events_by_block`: deposits, withdrawals, HyperEVM and wallet transfers, vaults, staking,
lending, rewards, fees and funding. History starts at 2025-09-27 09:00 UTC, the first hour both
datasets exist.

The lake bucket, its Glue table, the Athena API and the dashboard that shows a wallet's
transactions and realized PnL live in a separate repo,
[`hyperliquid-dashboard`](../hyperliquid-dashboard), which also owns the CloudFormation stack.

## The ETL in three steps (`hlfills/pipeline.py`)

1. **Status**: the newest `transactions/…/HH.parquet` in the lake is the watermark. There is no
   local database; the process reads it once at start and keeps it in memory.
2. **Retrieve**: list `node_fills_by_block` and `misc_events_by_block` from the watermark's day
   to today. Hour H is ready when both datasets have H **and** H+1.
3. **Output**: parse each ready hour, oldest first, write its Parquet file and `coverage.json`.
   That file is the new watermark. When nothing is ready, sleep 5 minutes.

Why wait for H+1: Hyperliquid uploads hour H at about H+1:02 and uploads it again at about
H+2:02, seconds before H+1's first upload. Once H+1 is in both datasets, H is final, so every
hour is processed exactly once. New transactions are searchable about 1–2 hours after they
happen. (The 23:00 hour is uploaded once, at 00:02, and is processed when 00:00 appears.)

A source hour that never appears while later hours do is logged and skipped. On an empty lake the
same loop catches up from 2025-09-27 09:00, one hour at a time, then keeps following.

## Data layout

```
s3://<lake>/transactions/dt=YYYY-MM-DD/HH.parquet   one file per source hour, sorted by wallet and time
s3://<lake>/coverage.json                           first and last published hour, and a sample wallet
```

The dashboard reads `coverage.json` too: its first and last hour are the search range when a user
leaves the dates empty, so a search with no dates covers everything published so far.

One row per wallet per transaction, from that wallet's side:

| column | meaning |
|---|---|
| `wallet` | the address the row belongs to |
| `tx_time` | UTC, milliseconds |
| `block_number`, `tx_hash` | empty hash for system events (funding, validator rewards) |
| `tx_type` | see below |
| `ticker` | perp coin (`BTC`, `xyz:TSLA`), spot pair (`HYPE/USDC`) or token (`USDC`, `XAUT0`) |
| `size` | **+** when the wallet's HyperCore balance is credited, **−** when debited. FUNDING: position size |
| `price` | USD per unit; ledger rows: `usdcValue / amount` |
| `usd_value` | size × price, same sign as size. FUNDING: the payment |
| `pnl` | closed PnL for trades, the payment for FUNDING, otherwise 0 |
| `fee` | **−** paid, **+** rebate, in USD. `sum(pnl) + sum(fee)` = net realized PnL |

Tx types:

| tx_type | source | size |
|---|---|---|
| `OPEN LONG`, `CLOSE LONG`, `OPEN SHORT`, `CLOSE SHORT`, `LONG > SHORT`, `SHORT > LONG` | perp fills (`dir`) | + buy / − sell |
| `CLOSE LONG - LIQUIDATION`, `CLOSE SHORT - LIQUIDATION` | fills where this wallet is the liquidated user | + / − |
| `BUY`, `SELL`, `SPOT DUST CONVERSION`, outcome-market types (`SETTLEMENT`, `SPLIT OUTCOME`, …) | spot and other fills (`dir`, as given) | + / − |
| `DEPOSIT`, `WITHDRAW` | Arbitrum USDC bridge | + / − |
| `FROM EVM`, `TO EVM` | `send` / `spotTransfer` with a HyperEVM system address | + / − |
| `TRANSFER IN`, `TRANSFER OUT` | `send`, `spotTransfer`, `internalTransfer`, `subAccountTransfer` between wallets | + / − |
| `TO VAULT`, `FROM VAULT` | vault deposits, withdrawals, leader commissions, distributions | − / + |
| `TO STAKING`, `FROM STAKING` | `cStakingTransfer` | − / + |
| `TO LENDING`, `FROM LENDING`, `BORROW`, `REPAY` | `borrowLend` | − / + / + / − |
| `SPOT TO PERP`, `PERP TO SPOT`, `PERP TO PERP` | moves between the wallet's own trading balances | unsigned |
| `DELEGATE`, `UNDELEGATE` | staking delegations to validators | unsigned |
| `FUNDING` | hourly funding per position | position size |
| `REWARD` | rewards claims, genesis allocations, validator rewards | + |
| `FEE` | account activation and gas auctions | − |
| `OTHER (<type>)` | anything unrecognised (e.g. ledger liquidation summaries, vault creation) | unsigned |

- Markets quoted in USDH/USDT0/USDE and builder-deployed perps treat the quote or collateral
  token as 1 USD. Spot fees taken in the bought token are converted at the fill price. A spot
  pair missing from `spotMeta` keeps its raw `@N` ticker and gets no USD figures.
- Hours are back-to-back block ranges with no gaps or overlaps.
- Files split on the node's clock, so an hour file can hold events from the last second of the
  previous hour. Queries filter on `tx_time` and read one extra day partition at the end.
- `CDeposit`/`CWithdrawal` events are skipped: `cStakingTransfer` records the same balance moves.
- 5,000-row groups with page indexes: a wallet lookup reads well under 1 MB per hour file.

The dashboard's Glue table mirrors these columns: change both together.

Measured on 2026-12-05 23:00 UTC: 431,950 fill rows and 381,082 misc rows (96% funding). Parsing
the fills peaks near 300 MB and the misc file near 220 MB on their own; the hour's block that
settles funding is one ~50 MB JSON line, whose deltas are decoded one at a time.

## Run

`hlfills` has no subcommands: it catches up, then follows new hours. It reads the lake's name from
`HLFILLS_BUCKET`, which `/etc/hlfills.env` holds. The stack (lake bucket included) is deployed
from `hyperliquid-dashboard`, whose `deploy.py env` writes that file:

```bash
cd ~/hyperliquid-dashboard && .venv/bin/python infra/deploy.py env | sudo tee /etc/hlfills.env
```

```
HLFILLS_BUCKET=hyperliquid-fills-live-lake-cscie90
AWS_DEFAULT_REGION=ap-northeast-1
```

### Set up (once per box)

```bash
cd ~/hyperliquid-fills-live
python3 -m venv .venv && .venv/bin/pip install -e '.[test]' 'botocore[crt]'
sudo cp hlfills.service /etc/systemd/system/ && sudo systemctl daemon-reload
sudo systemctl enable --now hlfills         # start now and at every boot
```

### As a service (normal)

systemd loads `/etc/hlfills.env` (`EnvironmentFile=`), uses the instance role, keeps downloads in
`/var/tmp`, caps memory at 900 MB, and restarts the process 30 s after any error.

```bash
systemctl status hlfills                    # running? restarts? memory
journalctl -u hlfills -f                    # follow the log ("published …" per hour)
sudo systemctl stop hlfills                 # pause; it resumes from the newest published hour
sudo systemctl start hlfills
sudo systemctl restart hlfills              # after editing /etc/hlfills.env or the code
sudo cp hlfills.service /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl restart hlfills
                                            # after editing hlfills.service
sudo systemctl disable --now hlfills        # stop, and don't start at boot
```

### By hand (debugging)

Stop the service first: only one `hlfills` may run at a time. This reproduces the service's
environment in the shell, then runs it in the foreground (Ctrl-C to stop):

```bash
sudo systemctl stop hlfills
cd ~/hyperliquid-fills-live
set -a; . /etc/hlfills.env; set +a          # HLFILLS_BUCKET, AWS_DEFAULT_REGION
AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null TMPDIR=/var/tmp .venv/bin/hlfills
sudo systemctl start hlfills                # when done
```

Dropping the `AWS_*=/dev/null` part runs it as your `aws login` session instead of the instance role.

Each restart resumes from the newest published hour; `coverage.json` in the lake, or the
dashboard's `GET /coverage`, shows how far it got.

To rebuild hours after a parser change, stop the service, delete the affected files from
`transactions/` (everything from the first affected hour onward, so the watermark moves back)
and start it again.

## Access

This box runs as the IAM instance role `hlfills-etl-box` (created outside the stack): read on
`hl-mainnet-node-data`, read/write/delete on buckets named `hyperliquid-fills-live-*`. The
service ignores `~/.aws/config` so an expired `aws login` session can't shadow the role. On
any other host, attach the stack's `EtlPolicyArn` to its role instead.

## Tests

```bash
.venv/bin/python -m pytest -q
```
