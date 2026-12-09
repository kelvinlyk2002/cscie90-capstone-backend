"""Parse one source hour (node_fills_by_block + misc_events_by_block) into one wallet-sorted table.

One row per wallet per transaction, from that wallet's side:

  size       + when the wallet's HyperCore balance is credited (buy, deposit, transfer in, from vault…),
             - when it is debited (sell, withdraw, transfer out, to vault…). Moves between the
             wallet's own trading balances (spot <-> perp) and staking delegations are unsigned.
             FUNDING rows carry the position size instead.
  usd_value  size x price, same sign as size (FUNDING: the payment).
  pnl        closed PnL for fills, the payment for FUNDING, otherwise 0.
  fee        signed as a PnL effect: negative = paid, positive = rebate. sum(pnl) + sum(fee) = net PnL.

Prices and USD values of markets quoted in USDH/USDT0/USDE, and of builder-deployed perps, treat the
quote or collateral token as 1 USD.
"""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, getcontext
import json
import re

import lz4.frame
import pyarrow as pa
import pyarrow.compute as pc

WALLET = re.compile(r"0x[0-9a-f]{40}")
DECIMAL = pa.decimal128(38, 18)
QUANTUM = Decimal("1e-18")
getcontext().prec = 80  # exact products and quotients before rounding to 18 places
CHUNK = 20_000
SCHEMA = pa.schema([
    ("wallet", pa.string()),
    ("tx_time", pa.timestamp("ms")),
    ("block_number", pa.int64()),
    ("tx_hash", pa.string()),
    ("tx_type", pa.dictionary(pa.int32(), pa.string())),
    ("ticker", pa.dictionary(pa.int32(), pa.string())),
    ("size", DECIMAL),
    ("price", DECIMAL),
    ("usd_value", DECIMAL),
    ("pnl", DECIMAL),
    ("fee", DECIMAL),
])
NAMES = SCHEMA.names
USD = {"USDC", "USDH", "USDT0", "USDE"}  # quote / collateral tokens counted as 1 USD
ZERO_HASH = "0x" + "0" * 64  # system events (funding, rewards) carry no transaction
HYPE_SYSTEM = "0x" + "2" * 40
FEE_KINDS = {"accountActivationGas", "gossipPriorityGasAuction", "deployGasAuction"}
REWARD_KINDS = {"rewardsClaim", "spotGenesis"}
LENDING = {"supply": ("TO LENDING", -1), "withdraw": ("FROM LENDING", 1),
           "borrow": ("BORROW", 1), "repay": ("REPAY", -1)}
SKIP = {"CDeposit", "CWithdrawal"}  # duplicated by cStakingTransfer ledger updates


def _ms(value):
    """'2026-12-05T22:59:59.836940197' (UTC, nanoseconds) -> epoch milliseconds."""
    whole, _, fraction = value.partition(".")
    seconds = datetime.fromisoformat(whole).replace(tzinfo=timezone.utc).timestamp()
    return int(seconds) * 1000 + int((fraction + "000")[:3])


def _dec(value):
    if value in (None, ""):
        return None
    try:
        return Decimal(value)
    except InvalidOperation as exc:
        raise ValueError(f"Not a decimal: {value!r}") from exc


def _out(value):
    """Decimal -> plain (38, 18) string, rounded to 18 places (Arrow's cast then checks it fits)."""
    return None if value is None else format(Decimal(value).quantize(QUANTUM), "f")


def _wallet(value, key):
    wallet = value.lower()
    if not WALLET.fullmatch(wallet):
        raise ValueError(f"Invalid wallet in {key}: {value}")
    return wallet


def is_system(address):
    """HyperCore <-> HyperEVM bridge addresses: 0x20 + zeros + token index, or 0x2222…2222 for HYPE."""
    return address == HYPE_SYSTEM or (address.startswith("0x20") and address[4:32] == "0" * 28)


def venue(dex):
    """send's sourceDex/destinationDex: 'spot' is spot; '' (main dex) and builder perp dexes are all PERP."""
    return "SPOT" if dex == "spot" else "PERP"


class Rows:
    def __init__(self):
        self.columns = {name: [] for name in NAMES}
        self.tables = []

    def add(self, wallet, tx_time, block_number, tx_hash, tx_type, ticker, size=None, price=None,
            usd_value=None, pnl=Decimal(0), fee=None):
        values = (wallet, tx_time, block_number, tx_hash, tx_type, ticker,
                  _out(size), _out(price), _out(usd_value), _out(pnl), _out(fee))
        for name, value in zip(NAMES, values):
            self.columns[name].append(value)
        if len(self.columns["wallet"]) >= CHUNK:
            self.flush()

    def flush(self):
        if not self.columns["wallet"]:
            return
        data = {f.name: pc.cast(pa.array(self.columns[f.name], pa.string()), DECIMAL) if f.type == DECIMAL
                else pa.array(self.columns[f.name], f.type) for f in SCHEMA}
        self.tables.append(pa.table(data, schema=SCHEMA))
        self.columns = {name: [] for name in NAMES}


def _lines(path):
    with lz4.frame.open(path, "rb") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


# ---- fills ----------------------------------------------------------------------------------

def _market(coin, pairs):
    """(ticker, base token, quote token) for a fill's coin. Spot coins are @N or BASE/QUOTE."""
    if coin in pairs:
        base, quote = pairs[coin]
        return f"{base}/{quote}", base, quote
    if coin.startswith("@") or "/" in coin:
        return coin, None, None  # spot pair missing from spotMeta: no USD conversion
    return coin, None, None if ":" in coin else "USDC"  # builder perps (dex:COIN): collateral counted as USD


def fill_row(rows, wallet, fill, block, pairs, key):
    coin, side = fill["coin"], fill["side"]
    if side not in ("A", "B") or not coin:
        raise ValueError(f"Invalid fill in {key}: {wallet} {coin} {side}")
    ticker, base, quote = _market(coin, pairs)
    price, size = _dec(fill["px"]), _dec(fill["sz"])
    if side == "A":
        size = -size
    usd = quote in USD or ":" in coin
    tx_type = (fill.get("dir") or ("Buy" if side == "B" else "Sell")).upper()
    liquidation = fill.get("liquidation")
    if isinstance(liquidation, dict) and str(liquidation.get("liquidatedUser", "")).lower() == wallet:
        tx_type += " - LIQUIDATION"
    paid = (_dec(fill.get("fee")) or Decimal(0)) + (_dec(fill.get("builderFee")) or Decimal(0))
    token = fill.get("feeToken")
    if base is not None and token == base:
        paid = paid * price  # spot fee taken in the bought token, converted to the quote
    elif not (token is None or token in USD or token == quote):
        paid = None
    rows.add(wallet, int(fill["time"]), block, fill.get("hash"), tx_type, ticker, size=size,
             price=price if usd else None, usd_value=size * price if usd else None,
             pnl=_dec(fill.get("closedPnl")) or Decimal(0), fee=-paid if usd and paid is not None else None)


def _fills(rows, path, key, pairs, stats):
    for item in _lines(path):
        block = int(item["block_number"])
        stats["min_block"] = block if stats["min_block"] is None else min(stats["min_block"], block)
        stats["max_block"] = block if stats["max_block"] is None else max(stats["max_block"], block)
        for wallet, fill in item["events"]:
            fill_row(rows, _wallet(wallet, key), fill, block, pairs, key)


# ---- misc events ----------------------------------------------------------------------------

def _usd_amount(token, amount, usdc_value):
    if usdc_value is not None:
        return usdc_value
    return amount if token in USD and amount is not None else None


def ledger_rows(rows, base, users, delta, key):
    kind = delta["type"]
    user = delta.get("user")

    def add(wallet, tx_type, token, size, usd=None, fee=None):
        if usd is None and token in USD and size is not None:
            usd = size
        price = abs(usd / size) if usd is not None and size else None
        rows.add(_wallet(wallet, key), *base, tx_type, token, size=size, price=price, usd_value=usd, fee=fee)

    def move(sender, receiver, token, amount, usdc_value=None, fee=None, fee_token=None,
             out_type="TRANSFER OUT", in_type="TRANSFER IN", src=None, dst=None):
        sender, receiver = _wallet(sender, key), _wallet(receiver, key)
        amount, usdc_value = _dec(amount), _dec(usdc_value)
        usd = _usd_amount(token, amount, usdc_value)
        fee = _dec(fee)
        if fee and fee_token not in USD:
            fee = fee * usd / amount if fee_token == token and usd is not None and amount else None
        fee = -fee if fee else None
        if sender == receiver:  # between the wallet's own balances: unsigned, route in the type
            add(sender, f"{src} TO {dst}", token, amount, usd, fee)
        elif is_system(receiver):
            add(sender, "TO EVM", token, -amount, None if usd is None else -usd, fee)
        elif is_system(sender):
            add(receiver, "FROM EVM", token, amount, usd)
        else:
            add(sender, out_type, token, -amount, None if usd is None else -usd, fee)
            add(receiver, in_type, token, amount, usd)

    if kind == "deposit":
        add(users[0], "DEPOSIT", "USDC", _dec(delta["usdc"]))
    elif kind == "withdraw":
        fee = _dec(delta.get("fee"))
        add(users[0], "WITHDRAW", "USDC", -_dec(delta["usdc"]), fee=-fee if fee else None)
    elif kind in ("send", "spotTransfer"):
        src, dst = (venue(delta.get("sourceDex")), venue(delta.get("destinationDex"))) if kind == "send" \
            else ("SPOT", "SPOT")
        move(user, delta["destination"], delta["token"], delta["amount"], delta.get("usdcValue"),
             delta.get("fee"), delta.get("feeToken") or delta["token"], src=src, dst=dst)
    elif kind in ("internalTransfer", "subAccountTransfer"):
        move(user, delta["destination"], "USDC", delta["usdc"], delta["usdc"], delta.get("fee"), "USDC",
             src="PERP", dst="PERP")
    elif kind == "accountClassTransfer":
        add(users[0], "SPOT TO PERP" if delta["toPerp"] else "PERP TO SPOT", "USDC", _dec(delta["usdc"]))
    elif kind == "perpDexClassTransfer":
        add(users[0], "SPOT TO PERP" if delta.get("toPerp") else "PERP TO SPOT", delta.get("token"),
            _dec(delta.get("amount")))
    elif kind == "cStakingTransfer":
        amount = _dec(delta["amount"])
        add(users[0], "TO STAKING" if delta["isDeposit"] else "FROM STAKING", delta["token"],
            -amount if delta["isDeposit"] else amount)
    elif kind == "borrowLend":
        operation = delta.get("operation")
        tx_type, sign = LENDING.get(operation, (f"LENDING {str(operation).upper()}", 1))
        token, amount = delta.get("token"), _dec(delta.get("amount"))
        add(users[0], tx_type, token, None if amount is None else sign * amount)
    elif kind == "vaultDeposit":
        move(users[0], delta["vault"], "USDC", delta["usdc"], delta["usdc"], out_type="TO VAULT")
    elif kind == "vaultWithdraw":
        net = delta.get("netWithdrawnUsd")
        move(delta["vault"], delta["user"], "USDC", net, net, in_type="FROM VAULT")
    elif kind in ("vaultLeaderCommission", "vaultDistribution"):
        add(user or users[0], "FROM VAULT", "USDC", _dec(delta.get("usdc")))
    elif kind in REWARD_KINDS:
        add(users[0], "REWARD", delta.get("token"), _dec(delta.get("amount")))
    elif kind in FEE_KINDS:
        token, amount = delta.get("token"), _dec(delta.get("amount"))
        usd = _usd_amount(token, amount, None)
        add(users[0], "FEE", token, None if amount is None else -amount,
            None if usd is None else -usd, None if usd is None else -usd)
    else:  # liquidations, vault creation and future types: unsigned amount, kind in the type
        token = delta.get("token") or ("USDC" if "usdc" in delta else None)
        amount = delta.get("amount", delta.get("usdc"))
        for wallet in users:
            add(wallet, f"OTHER ({kind})", token, _dec(amount) if isinstance(amount, str) else None)


def _funding(rows, base, delta, key):
    time, block, _ = base
    amount = _dec(delta["funding_amount"])
    rows.add(_wallet(delta["user"], key), time, block, None, "FUNDING", delta["coin"],
             size=_dec(delta.get("szi")), usd_value=amount, pnl=amount)


def misc_rows(rows, base, inner, key, stats):
    (kind, body), = inner.items()
    if kind == "LedgerUpdate":
        ledger_rows(rows, base, body["users"], body["delta"], key)
    elif kind == "Funding":
        for delta in body.get("deltas", []):
            _funding(rows, base, delta, key)
    elif kind == "Delegation":
        rows.add(_wallet(body["user"], key), *base, "UNDELEGATE" if body.get("is_undelegate") else "DELEGATE",
                 "HYPE", size=_dec(body.get("amount")))
    elif kind == "ValidatorRewards":
        for validator, amount in body.get("validator_to_reward", []):
            rows.add(_wallet(validator, key), *base, "REWARD", "HYPE", size=_dec(amount))
    elif kind in SKIP:
        pass
    elif isinstance(body, dict) and isinstance(body.get("user"), str):
        rows.add(_wallet(body["user"], key), *base, f"OTHER ({kind})", None)
    else:
        stats["skipped"][kind] = stats["skipped"].get(kind, 0) + 1  # no wallet, e.g. gossip auctions


FUNDING = '"Funding":{"deltas":['
DECODER = json.JSONDecoder()


def _array(text, index, emit=None):
    """Decode the JSON array items starting at `index` one at a time; return the index of its ']'."""
    while True:
        while text[index] in " \t\r\n,":
            index += 1
        if text[index] == "]":
            return index
        value, index = DECODER.raw_decode(text, index)
        if emit:
            emit(value)


def _block(line):
    """json.loads one block, except that funding deltas are left out and returned as (start) offsets.

    The block that settles hourly funding is one ~50 MB line; decoding it whole costs ~300 MB."""
    if len(line) < 1 << 20 or FUNDING not in line:
        return json.loads(line), []
    pieces, starts, at = [], [], 0
    found = line.find(FUNDING)
    while found != -1:
        begin = found + len(FUNDING)
        end = _array(line, begin)
        pieces.append(line[at:begin])
        starts.append(begin)
        at = end
        found = line.find(FUNDING, end)
    pieces.append(line[at:])
    return json.loads("".join(pieces)), starts


def _misc(rows, path, key, stats):
    with lz4.frame.open(path, "rb") as stream:
        for raw in stream:
            if not raw.strip():
                continue
            line = raw.decode()
            del raw
            item, starts = _block(line)
            block = int(item["block_number"])
            stats["min_block"] = block if stats["min_block"] is None else min(stats["min_block"], block)
            stats["max_block"] = block if stats["max_block"] is None else max(stats["max_block"], block)
            funding = iter(starts)
            for event in item["events"]:
                tx_hash = event.get("hash")
                base = (_ms(event["time"]), block, None if tx_hash in (None, ZERO_HASH) else tx_hash)
                inner = event["inner"]
                if starts and "Funding" in inner:
                    _array(line, next(funding), lambda delta: _funding(rows, base, delta, key))
                else:
                    misc_rows(rows, base, inner, key, stats)
            del line, item


def parse(sources, pairs):
    """Parse [(local_path, source_key)] for one hour. `pairs` maps spot coins to (base, quote).

    Returns (table sorted by wallet and time, stats)."""
    rows = Rows()
    stats = {"min_block": None, "max_block": None, "skipped": {}}
    # Misc first: its large funding block is parsed before the fills' Arrow columns accumulate.
    for path, key in sorted(sources, key=lambda source: not source[1].startswith("misc_events_by_block/")):
        if key.startswith("misc_events_by_block/"):
            _misc(rows, path, key, stats)
        else:
            _fills(rows, path, key, pairs, stats)
    rows.flush()
    if not rows.tables:
        return SCHEMA.empty_table(), stats
    table = pa.concat_tables(rows.tables)
    rows.tables = []
    order = pc.sort_indices(table, [("wallet", "ascending"), ("tx_time", "ascending")])
    columns = [table.column(name) for name in NAMES]
    del table
    for index, column in enumerate(columns):  # reorder one column at a time: peak is one extra column
        columns[index] = pc.take(column, order)
        del column
    return pa.table(columns, schema=SCHEMA), stats
