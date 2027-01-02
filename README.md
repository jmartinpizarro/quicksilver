# quicksilver
Station trading optimizer for EVE Online: Monte Carlo scenarios + MILP


## Prototyping workflow

The current scripts explore whether passive trading in Jita 4-4 is profitable
before building the simulator and the optimizer. Run everything from the
repository root.

### Setup

```bash
uv sync
uv run pre-commit install   # runs ruff format and ruff check on every commit
mkdir -p data/hist data/jita
```

### Steps

```bash
# 1. Daily history of The Forge, one file per day
uv run scripts/fetch.py history data/hist 2026-06-01 2026-12-31

# 2. Choose the liquid items
uv run scripts/liquid.py data/hist data/types.parquet

# 3. Sample week of the order book, every snapshot, liquid items only
uv run scripts/fetch.py orders data/jita 2026-12-07 2026-12-13 1 data/types.parquet

# 4. Optional: your real fees, from your skills and standings (see below)
uv run scripts/character.py data

# 5. Margins, estimated fills and a simple one-week simulation
uv run scripts/analyze.py data
```

| Step | Output | Notes |
|---|---|---|
| 1 | `data/hist/` | About 1 minute and 33 MB |
| 2 | `data/types.parquet` | Prints the items that qualify each month, then the number of distinct items |
| 3 | `data/jita/` | About 320 snapshots: 7 GB downloaded, 400 MB stored, roughly 15 minutes |
| 4 | `data/character.json` | Needs an EVE application and a browser login |
| 5 | Printed only | The sample week dates are hard-coded |

`fetch.py` skips files that already exist. If it prints `failed` or `no index`,
run the same command again.

Do not download the six months of order books yet. First use the sample week to
check how many snapshots per day are needed: fewer snapshots miss more trades.

### Connecting your character

Create an application at [developers.eveonline.com](https://developers.eveonline.com)
with the callback URL `http://localhost:8765/callback` and these read-only scopes:

- `esi-characters.read_standings.v1`
- `esi-markets.read_character_orders.v1`
- `esi-skills.read_skills.v1`
- `esi-wallet.read_character_wallet.v1`

`character.py` asks for its Client ID the first time. The secret key is not needed.
The login is stored in `~/.config/quicksilver/`, outside the repository.

### Concepts

- **Snapshot:** a copy of every open order at one instant (`ts`). It contains no
  trades; they are inferred by comparing consecutive snapshots. If an order loses
  volume, that part was filled. If it disappears, it was filled, cancelled or
  expired. There is one about every 30 minutes, with some gaps.
- **Liquid item:** in at least one month, a median above 200M ISK/day and at least
  50 trades/day, with 20 or more days of data. `analyze.py` is stricter: 100
  trades/day over the 30 days before the sample week.
- **Jita vs The Forge:** the order book keeps orders at Jita 4-4, plus buy orders
  placed elsewhere whose range reaches it (mostly in Perimeter), because they
  compete there. The daily history covers the whole region: there is no
  per-station version.

Data comes from [EVE Ref](https://data.everef.net). The jump map used to work out
order ranges comes from [Fuzzwork](https://www.fuzzwork.co.uk/dump/latest/csv/).
