# Examples: one station, from the API to GCS

Four files that follow a single station (La Tour-de-Peilz) through one extract run at `2026-09-20 12:30 UTC`.
They come from the real fixtures in `tests/fixtures/`, run through the real `Extract` code with a mocked transport and mocked GCS: no network, no GCP.

| File | Step | What it is |
|---|---|---|
| `1_master_response.json` | Input | The master endpoint answer, cut to one station (the real one has ~1,700 under `velospot.responseData`). Gives the station identity and its `detailsRoute`. |
| `2_station_page_raw.json` | Input | The per-station answer, byte for byte: JSON wrapping an escaped HTML fragment with the bike table. |
| `3_snapshot_data.json` | Output | What `data.json` holds: master fields + parsed `status` (bikes and totals). Pretty-printed here, compact in GCS. |
| `4_raw.jsonl` | Output | What `raw.jsonl` holds: one line per station, `{"station_id", "body"}`, with the page of file 2 untouched in `body`. |

Both outputs are written under `stations/raw_data/2026-09-20/12:30:00/`, `raw.jsonl` first, `data.json` last.

These files are excluded from the pre-commit hooks (like `tests/fixtures/`) so that the raw ones stay byte for byte as received. They are not regenerated automatically: if the parser or the snapshot shape changes, update them by hand.
