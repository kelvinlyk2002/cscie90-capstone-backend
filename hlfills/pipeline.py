"""The ETL in three steps, run by systemd as `hlfills` (env HLFILLS_BUCKET).

  1. Status    the newest hour file in the lake is the watermark (read once at start).
  2. Retrieve  list node_fills_by_block and misc_events_by_block for the hours after it. Hour H is
               ready when both datasets have H and H+1: Hyperliquid uploads H at ~H+1:02 and again
               at ~H+2:02, just before H+1's first upload, so once H+1 is there H is final.
  3. Output    parse each ready hour, in order, into transactions/dt=YYYY-MM-DD/HH.parquet, then
               rewrite coverage.json. The new file is the new watermark. Then sleep 5 minutes.

Any error ends the process; systemd restarts it, and step 1 picks up where it stopped.
"""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import gc
import json
import logging
import os
from pathlib import Path
import re
import tempfile
import time
import urllib.request

import boto3
from botocore.config import Config
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import transactions

log = logging.getLogger("hlfills")
REGION = "ap-northeast-1"
SOURCE_BUCKET = "hl-mainnet-node-data"
FILLS, MISC = "node_fills_by_block", "misc_events_by_block"
SOURCE_KEY = re.compile(r"([a-z_]+)/hourly/(\d{8})/([0-9]|1[0-9]|2[0-3])\.lz4")
SPOT_META = "https://api.hyperliquid.xyz/info"
START = datetime(2025, 9, 27, 9, tzinfo=timezone.utc)  # first hour with both fills and misc events
PREFIX = "transactions"
ROW_GROUP = 5_000  # small groups: a wallet lookup reads few bytes per hour file
HOUR = timedelta(hours=1)
IDLE_SECONDS = 300


def hour_id(hour):
    return hour.strftime("%Y-%m-%dT%H")


def output_key(hour):
    return f"{PREFIX}/dt={hour:%Y-%m-%d}/{hour:%H}.parquet"


# 1. Status ------------------------------------------------------------------------------------

def status(s3, bucket):
    """{"first": hour, "last": hour} of the published files (None, None for an empty lake)."""
    hours = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{PREFIX}/"):
        for obj in page.get("Contents", []):
            try:
                hours.append(datetime.strptime(obj["Key"], f"{PREFIX}/dt=%Y-%m-%d/%H.parquet")
                             .replace(tzinfo=timezone.utc))
            except ValueError:
                continue
    return {"first": min(hours, default=None), "last": max(hours, default=None)}


# 2. Retrieve ----------------------------------------------------------------------------------

def list_day(s3, day):
    """{hour: {dataset: (key, etag, size)}} for one UTC day's non-empty fills and misc files."""
    found = {}
    for dataset in (FILLS, MISC):
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket=SOURCE_BUCKET, Prefix=f"{dataset}/hourly/{day:%Y%m%d}/", RequestPayer="requester")
        for page in pages:
            for obj in page.get("Contents", []):
                match = SOURCE_KEY.fullmatch(obj["Key"])
                if match and match[1] == dataset and obj["Size"]:
                    hour = datetime.strptime(match[2], "%Y%m%d").replace(hour=int(match[3]), tzinfo=timezone.utc)
                    found.setdefault(hour, {})[dataset] = (obj["Key"], obj["ETag"], obj["Size"])
    return found


def ready_hours(s3, last, today=None):
    """[(hour, [fills file, misc file])] after `last` that are complete and final, oldest first."""
    first = last + HOUR if last else START
    today = today or datetime.now(timezone.utc).date()
    listing, day = {}, first.date()
    while day <= today:
        listing |= list_day(s3, day)
        day += timedelta(days=1)
    ready = [(hour, [files[FILLS], files[MISC]]) for hour, files in sorted(listing.items())
             if hour >= first and len(files) == 2 and len(listing.get(hour + HOUR, {})) == 2]
    if ready and ready[0][0] != first:
        log.warning("source hours %s to %s are missing; skipping them", hour_id(first), hour_id(ready[0][0] - HOUR))
    return ready


# 3. Output ------------------------------------------------------------------------------------

def spot_pairs():
    """Spot coin as it appears in fills (@107, PURR/USDC) -> (base token, quote token)."""
    request = urllib.request.Request(SPOT_META, data=b'{"type":"spotMeta"}', headers={"content-type": "application/json"})
    with urllib.request.urlopen(request, timeout=20) as response:
        meta = json.load(response)
    tokens = {token["index"]: token["name"] for token in meta["tokens"]}
    return {pair["name"]: (tokens[pair["tokens"][0]], tokens[pair["tokens"][1]]) for pair in meta["universe"]}


def download(s3, key, etag, size, target):
    response = s3.get_object(Bucket=SOURCE_BUCKET, Key=key, RequestPayer="requester", IfMatch=etag)
    with closing(response["Body"]) as body, open(target, "wb") as handle:
        for chunk in body.iter_chunks(chunk_size=1 << 20):
            handle.write(chunk)
    if target.stat().st_size != size:
        raise OSError(f"Incomplete download of {key}")


def sample_wallet(table):
    """A wallet with a handful of trades this hour, for the dashboard's sample button."""
    trades = table.filter(pc.not_equal(table["tx_type"].cast("string"), "FUNDING"))
    counts = [item for item in pc.value_counts(trades["wallet"]).to_pylist() if 5 <= item["counts"] <= 20]
    return max(counts, key=lambda item: (item["counts"], item["values"]))["values"] if counts else None


def output_hour(s3, bucket, hour, objects):
    """Download the hour's two source files, write one Parquet file, publish it. Returns a sample wallet."""
    started = time.monotonic()
    pairs = spot_pairs()
    with tempfile.TemporaryDirectory(prefix="hlfills-") as directory:
        local = []
        for index, (key, etag, size) in enumerate(objects):
            path = Path(directory) / f"source{index}.lz4"
            download(s3, key, etag, size, path)
            local.append((path, key))
        table, stats = transactions.parse(local, pairs)
        rows, sample = table.num_rows, sample_wallet(table)
        target = Path(directory) / "out.parquet"
        pq.write_table(table, target, compression="zstd", row_group_size=ROW_GROUP,
                       write_statistics=True, write_page_index=True)
        del table
        s3.upload_file(str(target), bucket, output_key(hour), ExtraArgs={"ContentType": "application/vnd.apache.parquet"})
    gc.collect()  # one hour peaks at a few hundred MB; release it before the next
    log.info("published %s rows=%d blocks=%s-%s in %.1fs%s", output_key(hour), rows, stats["min_block"],
             stats["max_block"], time.monotonic() - started, f" (no wallet: {stats['skipped']})" if stats["skipped"] else "")
    return sample


def catch_up(s3, bucket, state, today=None):
    """Steps 2 and 3: publish every ready hour after state["last"], advancing it. Returns the count."""
    done = 0
    for hour, objects in ready_hours(s3, state["last"], today):
        sample = output_hour(s3, bucket, hour, objects)
        state["first"], state["last"] = state["first"] or hour, hour
        if sample:
            state["sample_wallet"], state["sample_date"] = sample, hour.date().isoformat()
        coverage = {"first_hour": hour_id(state["first"]), "last_hour": hour_id(hour),
                    "updated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "sample_wallet": state.get("sample_wallet"), "sample_date": state.get("sample_date")}
        s3.put_object(Bucket=bucket, Key="coverage.json", Body=json.dumps(coverage, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        done += 1
    return done


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    pa.set_memory_pool(pa.system_memory_pool())  # return freed memory to the OS between hours
    bucket = os.environ["HLFILLS_BUCKET"]
    s3 = boto3.client("s3", region_name=REGION, config=Config(retries={"max_attempts": 10, "mode": "adaptive"}))
    state = status(s3, bucket)
    log.info("lake s3://%s holds %s to %s", bucket, *(state[k] and hour_id(state[k]) for k in ("first", "last")))
    while True:
        catch_up(s3, bucket, state)
        time.sleep(IDLE_SECONDS)
