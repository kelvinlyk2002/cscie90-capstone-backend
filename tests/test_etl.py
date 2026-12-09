from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path

import lz4.frame
import pyarrow.parquet as pq
import pytest

from hlfills import pipeline
from hlfills.transactions import parse

A = "0x" + "a" * 40
B = "0x" + "b" * 40
C = "0x" + "c" * 40
USDC_EVM = "0x2000000000000000000000000000000000000000"
TOKEN_EVM = "0x2000000000000000000000000000000000000168"
PAIRS = {"@107": ("HYPE", "USDC"), "PURR/USDC": ("PURR", "USDC")}
FILLS = "node_fills_by_block/hourly/20261205/23.lz4"
MISC = "misc_events_by_block/hourly/20261205/23.lz4"


def fill(tid, oid, coin="BTC", px="100.5", sz="0.2", side="B", direction="Open Long", **extra):
    return {"coin": coin, "px": px, "sz": sz, "side": side, "time": 1796511599836, "startPosition": "0",
            "dir": direction, "closedPnl": "0.0", "hash": "0x" + "1" * 64, "oid": oid, "crossed": True,
            "fee": "0.01", "tid": tid, "feeToken": "USDC", "twapId": None, **extra}


def by_block(path, blocks):
    lines = [json.dumps({"local_time": "2026-12-05T23:00:00.1", "block_time": f"2026-12-05T23:00:0{i}.250000000",
                         "block_number": number, "events": events}) for i, (number, events) in enumerate(blocks)]
    path.write_bytes(lz4.frame.compress(("\n".join(lines) + "\n").encode()))
    return path


def rows_of(table):
    return [{k: (str(v) if isinstance(v, Decimal) else v) for k, v in row.items()} for row in table.to_pylist()]


def test_fills_types_signs_and_fees(tmp_path):
    path = by_block(tmp_path / "h.lz4", [
        (10, [[B.upper().replace("0X", "0x"), fill(1, 7, closedPnl="0.45379", fee="-0.02539",
                                                     side="B", direction="Close Short", sz="0.01973", px="42896.0")],
              [A, fill(2, 8, side="A", direction="Close Long", liquidation={"liquidatedUser": A, "method": "market"})]]),
        (11, [[A, fill(3, 9, coin="@107", side="B", direction="Buy", px="30", sz="2", fee="0.002", feeToken="HYPE")],
              [C, fill(4, 10, coin="@999", side="A", direction="Sell")]]),
    ])
    table, stats = parse([(path, FILLS)], PAIRS)
    rows = rows_of(table)
    assert [r["wallet"] for r in rows] == [A, A, B, C]  # sorted by wallet, lower-cased
    assert stats["min_block"] == 10 and stats["max_block"] == 11
    liquidated, spot, close_short, unknown = rows
    assert close_short == {
        "wallet": B, "tx_time": datetime(2026, 12, 5, 22, 59, 59, 836000), "block_number": 10,
        "tx_hash": "0x" + "1" * 64, "tx_type": "CLOSE SHORT", "ticker": "BTC", "size": "0.019730000000000000",
        "price": "42896.000000000000000000", "usd_value": "846.338080000000000000",
        "pnl": "0.453790000000000000", "fee": "0.025390000000000000"}  # rebate is a positive fee
    assert liquidated["tx_type"] == "CLOSE LONG - LIQUIDATION" and liquidated["size"].startswith("-0.2")
    assert liquidated["usd_value"] == "-20.100000000000000000" and liquidated["fee"] == "-0.010000000000000000"
    # Spot: named ticker, fee taken in the bought token converted at the fill price.
    assert spot["ticker"] == "HYPE/USDC" and spot["tx_type"] == "BUY" and spot["fee"] == "-0.060000000000000000"
    # A spot pair missing from spotMeta keeps its raw coin and gets no USD figures.
    assert unknown["ticker"] == "@999" and unknown["usd_value"] is None and unknown["fee"] is None


def ledger_update(users, **delta):
    return {"time": "2026-12-05T23:00:01.500000000", "hash": "0x" + "9" * 64,
            "inner": {"LedgerUpdate": {"users": users, "delta": delta}}}


def misc(path, events, pad=0):
    line = json.dumps({"local_time": "2026-12-05T23:00:02", "block_time": "2026-12-05T23:00:01.400000000",
                       "block_number": 77, "events": events, "pad": "x" * pad}, separators=(",", ":"))
    path.write_bytes(lz4.frame.compress((line + "\n").encode()))
    return path


FUNDING = {"time": "2026-12-05T23:00:00.036868461", "hash": "0x" + "0" * 64, "inner": {"Funding": {"deltas": [
    {"user": A, "coin": "BTC", "funding_amount": "-1.25", "szi": "3.5", "funding_rate": "0.0000125"},
    {"user": B, "coin": "xyz:TSLA", "funding_amount": "0.5", "szi": "-2", "funding_rate": "0.0001"}]}}}


@pytest.mark.parametrize("pad", [0, 2 << 20])  # a large line takes the streaming funding path
def test_misc_types_and_signs(tmp_path, pad):
    send = dict(type="send", user=A, destination=B, sourceDex="", destinationDex="spot", token="USDC",
                amount="5.0", usdcValue="5.0", fee="0.1", nativeTokenFee="0.0", nonce=1, feeToken="")
    events = [
        ledger_update([A], type="deposit", usdc="100.0"),
        ledger_update([A], type="withdraw", usdc="40.0", nonce=1, fee="1.0"),
        ledger_update([A, B], **send),
        ledger_update([A], **dict(send, destination=A, sourceDex="spot", destinationDex="xyz")),
        ledger_update([A, USDC_EVM], **dict(send, destination=USDC_EVM, sourceDex="spot")),
        ledger_update([TOKEN_EVM, B], type="spotTransfer", token="XAUT0", amount="0.02", usdcValue="74.442",
                      user=TOKEN_EVM, destination=B, fee="0.0", nativeTokenFee="0.0", nonce=2, feeToken=""),
        ledger_update([A], type="accountClassTransfer", usdc="3.0", toPerp=True),
        ledger_update([A, C], type="vaultDeposit", vault=C, usdc="9.0"),
        ledger_update([A], type="cStakingTransfer", token="HYPE", amount="2", isDeposit=True),
        ledger_update([A], type="borrowLend", operation="supply", token="USDC", amount="4"),
        ledger_update([A], type="somethingNew", usdc="1.5"),
        FUNDING,
        {"time": "2026-12-05T23:00:01.6", "hash": "0x" + "8" * 64, "inner": {"CDeposit": {"user": A, "amount": "2"}}},
        {"time": "2026-12-05T23:00:01.7", "hash": "0x" + "7" * 64,
         "inner": {"Delegation": {"user": A, "validator": C, "amount": "2", "is_undelegate": False}}},
        {"time": "2026-12-05T23:00:00.1", "hash": "0x" + "0" * 64,
         "inner": {"GossipPriorityAuctionRestart": {"slot_id": 0, "previous_winner": None, "end_gas": "1"}}},
    ]
    table, stats = parse([(misc(tmp_path / "m.lz4", events, pad), MISC)], PAIRS)
    rows = rows_of(table)
    assert stats["skipped"] == {"GossipPriorityAuctionRestart": 1} and stats["min_block"] == 77
    assert [r["wallet"] for r in rows] == sorted(r["wallet"] for r in rows)
    got = {(r["wallet"], r["tx_type"], r["ticker"], r["size"], r["usd_value"], r["fee"]) for r in rows}
    d = lambda v: None if v is None else str(Decimal(v).quantize(Decimal("1e-18")))
    assert got == {(w, t, k, d(s), d(u), d(f)) for w, t, k, s, u, f in [
        (A, "DEPOSIT", "USDC", "100", "100", None),
        (A, "WITHDRAW", "USDC", "-40", "-40", "-1"),
        (A, "TRANSFER OUT", "USDC", "-5", "-5", "-0.1"),
        (B, "TRANSFER IN", "USDC", "5", "5", None),
        (A, "SPOT TO PERP", "USDC", "5", "5", "-0.1"),
        (A, "TO EVM", "USDC", "-5", "-5", "-0.1"),
        (B, "FROM EVM", "XAUT0", "0.02", "74.442", None),
        (A, "SPOT TO PERP", "USDC", "3", "3", None),
        (A, "TO VAULT", "USDC", "-9", "-9", None),
        (C, "TRANSFER IN", "USDC", "9", "9", None),
        (A, "TO STAKING", "HYPE", "-2", None, None),
        (A, "TO LENDING", "USDC", "-4", "-4", None),
        (A, "OTHER (somethingNew)", "USDC", "1.5", "1.5", None),
        (A, "FUNDING", "BTC", "3.5", "-1.25", None),
        (B, "FUNDING", "xyz:TSLA", "-2", "0.5", None),
        (A, "DELEGATE", "HYPE", "2", None, None),
    ]}
    evm = next(r for r in rows if r["tx_type"] == "FROM EVM")
    assert evm["price"] == "3722.100000000000000000" and evm["pnl"] == "0E-18"
    funding = next(r for r in rows if r["tx_type"] == "FUNDING" and r["wallet"] == A)
    assert funding["tx_hash"] is None and funding["price"] is None and funding["pnl"] == "-1.250000000000000000"
    assert funding["tx_time"] == datetime(2026, 12, 5, 23, 0, 0, 36000)


class FakeS3:
    """Just enough of the S3 client for the pipeline: a source bucket and a lake bucket."""

    def __init__(self, fixtures):
        self.source = fixtures  # key -> (path, etag)
        self.lake = {}  # key -> bytes

    def get_paginator(self, name):
        fake = self

        class Paginator:
            def paginate(self, Bucket, Prefix, **_):
                if Bucket == pipeline.SOURCE_BUCKET:
                    contents = [{"Key": k, "ETag": e, "Size": p.stat().st_size}
                                for k, (p, e) in fake.source.items() if k.startswith(Prefix)]
                else:
                    contents = [{"Key": k} for k in fake.lake if k.startswith(Prefix)]
                yield {"Contents": contents}
        return Paginator()

    def get_object(self, Bucket, Key, RequestPayer, IfMatch):
        path, etag = self.source[Key]
        assert IfMatch == etag

        class Body:
            def iter_chunks(self, chunk_size):
                yield path.read_bytes()

            def close(self):
                pass
        return {"Body": Body()}

    def upload_file(self, filename, bucket, key, ExtraArgs):
        self.lake[key] = Path(filename).read_bytes()

    def put_object(self, Bucket, Key, Body, **_):
        self.lake[Key] = Body


def hour_files(tmp_path, day, hour, trades=()):
    """Source fixtures for one hour: a fills file and a misc file."""
    stamp = f"{day:%Y%m%d}"
    fills = by_block(tmp_path / f"f{stamp}{hour}.lz4", [(10, list(trades))])
    other = misc(tmp_path / f"m{stamp}{hour}.lz4", [FUNDING])
    return {f"node_fills_by_block/hourly/{stamp}/{hour}.lz4": (fills, f'"f{hour}"'),
            f"misc_events_by_block/hourly/{stamp}/{hour}.lz4": (other, f'"m{hour}"')}


DAY = datetime(2026, 12, 5, tzinfo=timezone.utc)


def test_ready_hours_wait_for_the_next_hour_in_both_datasets(tmp_path):
    files = {**hour_files(tmp_path, DAY, 21), **hour_files(tmp_path, DAY, 22), **hour_files(tmp_path, DAY, 23)}
    del files["misc_events_by_block/hourly/20261205/23.lz4"]  # 23's misc not uploaded yet
    s3 = FakeS3(files)
    last = DAY.replace(hour=20)
    ready = pipeline.ready_hours(s3, last, today=DAY.date())
    # 21 is final (22 is complete); 22 waits for 23 in both datasets; 23 waits for 00.
    assert [hour.hour for hour, _ in ready] == [21]
    assert [key for key, _, _ in ready[0][1]] == ["node_fills_by_block/hourly/20261205/21.lz4",
                                                   "misc_events_by_block/hourly/20261205/21.lz4"]
    assert pipeline.ready_hours(s3, DAY.replace(hour=21), today=DAY.date()) == []


def test_ready_hours_cross_midnight_and_start(tmp_path):
    tomorrow = DAY + timedelta(days=1)
    s3 = FakeS3({**hour_files(tmp_path, DAY, 23), **hour_files(tmp_path, tomorrow, 0)})
    assert [h for h, _ in pipeline.ready_hours(s3, DAY.replace(hour=22), today=tomorrow.date())] == [DAY.replace(hour=23)]
    # An empty lake starts at the first hour with both datasets.
    assert pipeline.ready_hours(FakeS3({}), None, today=pipeline.START.date()) == []


def test_catch_up_publishes_in_order_and_advances_the_watermark(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "spot_pairs", lambda: PAIRS)
    trades = [[A, fill(i, i, sz="1")] for i in range(1, 7)]
    s3 = FakeS3({**hour_files(tmp_path, DAY, 21, trades), **hour_files(tmp_path, DAY, 22),
                 **hour_files(tmp_path, DAY, 23)})
    state = pipeline.status(s3, "lake")
    assert state == {"first": None, "last": None}
    state["last"] = DAY.replace(hour=20)  # pretend 20:00 is published

    assert pipeline.catch_up(s3, "lake", state, today=DAY.date()) == 2  # 21 and 22; 23 is not final yet
    assert state["last"] == DAY.replace(hour=22) and state["first"] == DAY.replace(hour=21)
    out = tmp_path / "out.parquet"
    out.write_bytes(s3.lake["transactions/dt=2026-12-05/21.parquet"])
    assert pq.read_table(out).num_rows == 8  # 6 trades + 2 funding rows
    coverage = json.loads(s3.lake["coverage.json"])
    assert (coverage["first_hour"], coverage["last_hour"]) == ("2026-12-05T21", "2026-12-05T22")
    assert coverage["sample_wallet"] == A and coverage["sample_date"] == "2026-12-05"

    assert pipeline.catch_up(s3, "lake", state, today=DAY.date()) == 0  # nothing new
    assert pipeline.status(s3, "lake") == {"first": DAY.replace(hour=21), "last": DAY.replace(hour=22)}


def test_missing_source_hours_are_skipped(tmp_path):
    s3 = FakeS3({**hour_files(tmp_path, DAY, 3), **hour_files(tmp_path, DAY, 4)})
    ready = pipeline.ready_hours(s3, DAY.replace(hour=0), today=DAY.date())
    assert [h.hour for h, _ in ready] == [3]  # 01-02 never published: logged and skipped


def test_output_key():
    assert pipeline.output_key(DAY.replace(hour=7)) == "transactions/dt=2026-12-05/07.parquet"
