# Shipping Data Pipeline

Collect, store, and analyze publicly available shipping data — vessel movements, port calls, freight rates, oil trade, and maritime risk.

## Quick Start

```bash
# Install dependencies
uv sync

# Run tests
uv run python -m pytest tests/ -q

# Lint and type check
uv run ruff check .
uv run mypy src/
```

## Installation

### Prerequisites

- Python 3.12+
- [uv](https://docs.astral.sh/uv/) package manager

### Setup

```bash
git clone https://github.com/Zanderl1987/ShippingDataPipeline.git
cd ShippingDataPipeline
uv sync
cp .env.example .env
# Edit .env with your API keys (optional — many sources work without auth)
```

## Configuration

API keys are configured via environment variables or `.env` file:

| Variable | Source | Required |
|----------|--------|----------|
| `AISSTREAM_API_KEY` | AISStream.io | No (free registration) |
| `GFW_API_TOKEN` | Global Fishing Watch | No (free registration) |
| `VESSELAPI_API_KEY` | VesselAPI | No (free tier) |
| `SHIPLOOKUP_API_KEY` | ShipLookup | No (free tier) |
| `UN_COMTRADE_API_KEY` | UN Comtrade | No (free registration) |
| `BARENTSWATCH_TOKEN` | BarentsWatch | No (free registration) |
| `EIA_API_KEY` | EIA Petroleum | No (free registration) |
| `HORMUZ_API_KEY` | Hormuz Monitor | No (free tier) |
| `OILPRICEAPI_API_KEY` | OilPriceAPI | No (free tier) |
| `NYSHEX_API_KEY` | NYSHEX NYFI index | No (free account) |

**Sources that require no auth:** Axiomancer, Open-Meteo, Eagle Intelligence, IMF PortWatch, TankerMap, JODI-Oil, Digitraffic

## CLI Commands

```bash
sdp overview      # Pipeline overview — sources, row counts
sdp vessels       # Active vessels (with date/source filters)
sdp ports         # Port activity metrics
sdp congestion    # Port congestion estimates
sdp destinations  # Vessel destination summary
sdp routes        # Port-to-port route pairs
sdp weather       # Recent marine weather data
sdp status        # Pipeline health — staleness, null rates
sdp collect       # Run data collection manually
sdp quality       # Detailed quality metrics
```

### CLI Examples

```bash
# Show vessels from last 7 days
sdp vessels --date-from 2024-01-01 --date-to 2024-01-07

# Run collection for specific sources only
sdp collect --sources axiomancer open_meteo

# Force collection even if recently run
sdp collect --force

# Show only quality warnings
sdp status --warnings-only
```

## Port Disruption Watch

A weekly early warning for sudden drops in ship calls at ~690 ports, built from this
pipeline's data: [GitHub Pages](https://zanderl1987.github.io/ShippingDataPipeline/) ·
[Hugging Face Space](https://huggingface.co/spaces/ZanderL1337/port-disruption-watch).

- **What it predicts:** the chance that a port's calls fall 30%+ below its usual level
  (and outside its normal swings, and not a repeat of last year's holiday dip), for last
  week, this week and next week, right after IMF PortWatch's Tuesday release.
- **How well:** in a 2023–2026 backtest (retrained every 12 weeks on past data only),
  the weekly top 1% of ports are disrupted 11.8% of the time, against 0.8% for a random
  port and 7.9% for the best simple rule (a port whose calls are already falling). The
  chances are calibrated: of the port-weeks it gave a 20–40% chance, 27% dropped.
- **Where it fails:** typhoons (GDACS often lists them late or not at all) and slow
  shifts like the Red Sea diversions, which the "usual level" absorbs.
- **Code:** `src/ml/disruption_warning/` (labels, baselines, features, `train.py`
  backtest, `predict.py` live run, `dashboard.py`). The weekly job is
  `.github/workflows/warning.yml`; every warning is kept in the
  [warnings history](https://huggingface.co/datasets/ZanderL1337/port-disruption-warnings).
- **Write-up:** [`src/ml/disruption_warning/README.md`](src/ml/disruption_warning/README.md)
  (method, results, limits, and why it doesn't push alerts).

**Notebooks:** [`notebooks/shipping_eda.ipynb`](notebooks/shipping_eda.ipynb) (DuckDB tour of
the datasets) and [`notebooks/databricks/shipping_lakehouse.py`](notebooks/databricks/shipping_lakehouse.py)
(Databricks: Delta tables, the route-shift measurement rebuilt in Spark SQL and matched to
`route_shift`, a chokepoint early-flag model with MLflow, and a streaming ingest replay).

## Data Sources (45 collectors)

45 collectors from 35 sources. Some sources feed several collectors: IMF PortWatch 6, Digitraffic 4,
and Open-Meteo and OilPriceAPI 2 each. The full registry is `get_collectors()` in
[`src/monitoring/collect_all.py`](src/monitoring/collect_all.py).

### AIS Tracking (No Auth)
| Collector | Data | Schedule |
|-----------|------|----------|
| Axiomancer | Global AIS positions, tanker filter | Daily |
| Open-Meteo | Marine weather forecasts + land weather | Daily |
| Eagle Intelligence | Chokepoint risk scores (6 straits) | Daily |
| Digitraffic | Baltic Sea AIS positions + vessels + port calls + ports (Finnish ports) | Daily / Weekly |

### AIS Tracking (Free Registration)
| Collector | Data | Auth |
|-----------|------|------|
| Global Fishing Watch | AIS + fishing events (2012+) | Bearer token |
| VesselAPI | Port events + vessel lookup | Bearer token |
| BarentsWatch | Norwegian waters AIS | Bearer token |
| AISStream | Real-time AIS WebSocket | API key |

### Trade & Registry (Free Registration)
| Collector | Data | Auth |
|-----------|------|------|
| UN Comtrade | Global trade flows | API key |
| ShipLookup | Vessel registry (1K credits/mo) | API key |
| NOAA MarineCadastre | US waters historical AIS | None |

### Oil & Energy (Free)
| Collector | Data | Auth |
|-----------|------|------|
| EIA Petroleum | US crude stocks, refinery, imports | API key |
| JODI-Oil | Global oil production/trade | None (CSV) |
| IMF PortWatch | Chokepoint transits + capacity | None (ArcGIS) |
| IMF PortWatch ports | Daily port calls + import/export tonnes (~2,000 ports), port profiles, monthly trade nowcasts, disruption events | None (ArcGIS) |
| TankerMap | Live tanker positions, port calls | None |
| Hormuz Monitor | Risk scores, oil prices, VLCC rates | API key |
| OilPriceAPI | Oil price benchmarks + freight indices | API key |
| FRED | WTI and Brent daily prices | None (CSV) |

### Trade & Agriculture
| Collector | Data | Auth |
|-----------|------|------|
| US Census intltrade | Monthly US imports and exports by HS code and partner | API key |
| USDA Export Sales | Weekly corn, soybean and wheat export sales by destination | None |
| USDA WASDE | Monthly supply-and-demand balance sheets, each report as published | None |
| Eurostat Comext | EU trade with every partner country | None (SDMX) |
| Eurostat maritime | Annual freight through EU ports (`mar_go_aa`) | None |

### Ports, Freight & Registries
| Collector | Data | Auth |
|-----------|------|------|
| UN/LOCODE | Global port and location code list (116K+ locations) | None |
| USACE principal ports | Annual cargo tonnage for ~150 US ports | None (ArcGIS) |
| Port of Los Angeles | Monthly container throughput (TEU) | None |
| Singapore MPA | Vessel arrivals, calls and fleet registry | None |
| Seafarer Index | Vessel and port registry | None |
| NYSHEX NYFI | Weekly container-freight index | API key |
| FreightPulse | Marine bunker and road diesel prices | None |
| BTS T-100 | US air cargo freight by route | None |

### Risk, Weather & Macro
| Collector | Data | Auth |
|-----------|------|------|
| OFAC SDN | Sanctioned people, companies and vessels (daily) | None |
| NY Fed GSCPI | Global Supply Chain Pressure Index (monthly) | None |
| NOAA ERDDAP | Sea surface temperature (MUR SST) | None |
| NOAA Storm Events | Severe weather with damage estimates | None |

## Project Structure

```
src/
├── config.py              # Environment-based configuration
├── collectors/            # Collector modules (45 registered collectors)
│   ├── axiomancer.py      # Global AIS (no auth)
│   ├── open_meteo.py      # Marine weather
│   ├── eagle_intelligence.py  # Chokepoint risk
│   ├── global_fishing_watch.py  # AIS + fishing events
│   ├── vesselapi.py       # Port events + vessels
│   ├── un_comtrade.py     # Global trade flows
│   ├── eia_petroleum.py   # US petroleum data
│   ├── jodi_oil.py        # Global oil trade
│   ├── imf_portwatch.py   # Chokepoint transits
│   ├── portwatch_ports.py # Port activity, profiles, TradeNow, disruptions
│   ├── tankermap.py       # Tanker positions
│   ├── hormuz_monitor.py  # Risk + oil prices
│   ├── digitraffic.py     # Baltic AIS + vessels + port calls
│   ├── oilpriceapi.py     # Oil benchmarks + freight indices
│   └── ...
├── storage/               # DuckDB + Parquet storage
│   ├── schema.py          # 40 table definitions
│   ├── writer.py          # write_raw(), write_curated()
│   ├── reader.py          # query(), read_dataset()
│   └── tracker.py         # SourceTracker, TimedCollector
├── curation/              # Dedup, validation, enrichment
├── analytics/             # Routes, congestion, trade flow, reports
└── monitoring/            # Quality, notifications, collection orchestrator
    ├── quality.py         # Row counts, null rates, staleness
    ├── notify.py          # Slack/Discord, email, log file
    └── collect_all.py     # Run all collectors with scheduling
```

## Storage

- **DuckDB** — SQL query engine (`storage/pipeline.db`)
- **Parquet** — Columnar file storage (`storage/parquet/raw/{source}/`)
- **40 tables** defined in `src/storage/schema.py` (37 data tables plus the `schema_migrations`, `lineage_events` and `source_tracking` bookkeeping tables): air_cargo, ais_positions, carriers, chokepoint_profiles, chokepoint_status, chokepoint_transits, disruption_events, freight_rates, fuel_prices, lineage_events, marine_weather, maritime_freight, oil_inventories, oil_prices, oil_trade, port_activity, port_calls, port_congestion, port_metrics, port_profiles, port_tonnage_us, port_volumes, ports, sanctions, schema_migrations, source_tracking, storm_events, supply_chain_disruptions, supply_chain_index, trade_flow, trade_nowcast, us_export_sales, us_trade_partners, us_trade_products, usda_wasde, vessel_registry, vessel_safety, vessel_tracks_us, vessels, weather

### Querying Data

```python
from src.storage.reader import query, read_dataset

# SQL query
df = query("SELECT * FROM ais_positions WHERE source = ? LIMIT 100", ["axiomancer"])

# Read with filters
df = read_dataset(
    "port_calls",
    date_from=date(2024, 1, 1),
    date_to=date(2024, 1, 31),
    source="vesselapi",
    limit=1000,
)

# List all sources with row counts
from src.storage.reader import list_sources
sources = list_sources()
```

## GitHub Actions

The pipeline runs automatically via GitHub Actions:

- **Schedule:** Daily at 06:00 UTC
- **Manual trigger:** Actions → "Collect Data" → Run workflow
- **Steps:** Lint → Type check → Test → Seed from HuggingFace → Collect → Quality gate → Publish to HuggingFace → Artifacts
- **HuggingFace is the store of record.** Each run starts from an empty database, loads the
  published tables (`seed_from_huggingface.py`), upserts new data on top, and republishes.
  Large histories (e.g. `port_activity`, ~6M rows) are backfilled only in CI
  (`SDP_ALLOW_BULK_BACKFILL=true`); local runs stay incremental to keep disk use small.

### Setup GitHub Secrets

Go to your repo → Settings → Secrets and variables → Actions → New repository secret:

| Secret Name | Value |
|-------------|-------|
| `AISSTREAM_API_KEY` | Your AISStream API key |
| `GFW_API_TOKEN` | Your GFW token |
| `EIA_API_KEY` | Your EIA API key |
| `HORMUZ_API_KEY` | Your Hormuz Monitor key |
| `OILPRICEAPI_API_KEY` | Your OilPriceAPI key |

Sources without auth (Axiomancer, Open-Meteo, Eagle Intelligence, PortWatch, TankerMap, JODI-Oil, Digitraffic) run without secrets.

## Notifications

Configure notifications in `.env`:

```bash
# Slack or Discord webhook
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/...

# Email (optional)
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=your@email.com
SMTP_PASSWORD=your-app-password
EMAIL_FROM=your@email.com
EMAIL_TO=alerts@example.com
```

## Testing

```bash
# Run all tests
uv run python -m pytest tests/ -q

# Run specific test module
uv run python -m pytest tests/collectors/test_axiomancer.py -v

# Run with coverage
uv run python -m pytest tests/ --cov=src --cov-report=term-missing
```

## Documentation

- [Project Plan](staging/PLAN.md)
- [Data Sources Catalog](staging/DATA_SOURCES.md)
- [Session Notes](staging/SESSION_NOTES.md)
- [Remaining Work](staging/REMAINING_WORK.md)

## License

Data sources are used under their respective licenses (CC BY 4.0 where applicable). Code in this repository is for research and analysis purposes.
