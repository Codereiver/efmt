# efmt — Multi-threaded Cato eventsFeed client

A Python 3 client for Cato Networks' `eventsFeed` GraphQL API, designed for
high-throughput collection from a single account. Events are written to a
local file as one JSON object per line.

## Requirements

- Python 3 (standard library only — no external dependencies)
- A Cato API key with access to the target account ID

## Quick start

```bash
# Start from the beginning of the event queue, run for five minutes:
python3 efmt.py -K <api_key> -I <account_id> -m "" -r 300 -v

# Resume from the persisted markers (default), run until Ctrl-C:
python3 efmt.py -K <api_key> -I <account_id> -v
```

Events land in `./events.jsonl` unless `-o` is given. Use `-v` to see
per-iteration metrics on stderr.

## How it works

The `eventsFeed` API returns events in batches, and each response carries
an opaque cursor (a "marker") that the client must send with its next
request. This dependency is strictly serial, so a single chain of
requests is capped by the per-call round-trip time.

`efmt.py` runs three parallel fetch chains, each filtered on a disjoint
subset of `event_sub_type` values:

| Chain   | Filter                                                          |
| ------- | --------------------------------------------------------------- |
| `ifw`   | `event_sub_type` IN (`Internet Firewall`)                       |
| `wfw`   | `event_sub_type` IN (`WAN Firewall`)                            |
| `other` | `event_sub_type` NOT IN (`Internet Firewall`, `WAN Firewall`)   |

The API maintains markers per filter, so the chains advance
independently. The three filters are disjoint and exhaustive, so every
event is collected exactly once across the chains. In a typical
deployment this yields roughly 1.5–2× the throughput of a single-chain
client.

Within a chain, the main thread reads only enough of each HTTP response
to extract the next marker, then hands the open response to a worker
thread and fires the next request. Workers drain the body, parse the
JSON, and append records to the shared output file. HTTP connections are
kept alive and reused across requests.

## Command-line options

| Option             | Default            | Description                                                                    |
| ------------------ | ------------------ | ------------------------------------------------------------------------------ |
| `-K API_KEY`       | required           | Cato API key                                                                   |
| `-I ACCOUNT_ID`    | required           | Target account ID                                                              |
| `-m MARKER`        | load from files    | Initial marker (use `""` to start from the head of each chain's queue)         |
| `-c MARKER_PREFIX` | `./config`         | Marker file prefix; per-chain files are `{prefix}_{chain}.txt`                 |
| `-o OUTPUT_FILE`   | `./events.jsonl`   | Output file (JSON-per-line, appended)                                          |
| `-r SECONDS`       | unlimited          | Stop after N seconds                                                           |
| `-T WORKERS`       | 20                 | Max concurrent workers per chain (up to 3×T total threads)                     |
| `-v`               | off                | `-v` prints per-iteration metrics; `-vv` prints debug detail                   |

`--help` prints the same information.

## Output format

Each line of the output file is a single JSON object representing one
event. `event_timestamp` is the first key, followed by the fields from
the event's `fieldsMap`:

```json
{"event_timestamp":"2024-...","account_id":"...","event_type":"...","event_sub_type":"Internet Firewall", ...}
```

The output file is opened in append mode, so successive runs accumulate
records.

## Marker files

Each chain persists its cursor to a separate file so that queue position
survives restarts. With the default `-c` prefix:

```
./config_ifw.txt
./config_wfw.txt
./config_other.txt
```

To restart a single chain from the head of its queue, delete its marker
file and re-run. To restart all three, either delete all three files or
pass `-m ""`.

## Iteration metrics

Running with `-v` prints a line per iteration per chain, for example:

```
2024-04-23 15:21:04,112 INFO efmt.ifw ifw-fetch iter=47 fetched=500 total=23500 api_calls=47 elapsed=72.3s rate=325/s cpm=39 cpm10=42 wc=3
```

| Field        | Meaning                                                            |
| ------------ | ------------------------------------------------------------------ |
| `iter`       | Iteration count for this chain                                     |
| `fetched`    | Events returned in the most recent batch                           |
| `total`      | Cumulative events collected by this chain                          |
| `api_calls`  | Cumulative API calls made by this chain                            |
| `elapsed`    | Chain's runtime in seconds                                         |
| `rate`       | Average events/second for this chain                               |
| `cpm`        | Average calls/minute for this chain                                |
| `cpm10`      | Calls/minute over the most recent 10 calls                         |
| `wc`         | Workers currently in flight for this chain                         |

A final summary line prints the combined totals across all three chains.

## Caveats

- **TLS certificate verification is disabled** on the API connection. To
  enable it, replace `ssl._create_unverified_context()` with a default
  context or one using a pinned CA bundle.

- **Abnormal termination can lose in-flight events.** Markers are
  persisted as soon as each response is received, before the
  corresponding batch has been written to the output file. If the
  process is killed mid-batch, the records in flight are not written
  and cannot be re-fetched — the marker has advanced past them. The
  events remain visible in the Cato Management Application but are not
  re-readable through this API. This trade-off is essential for
  throughput.

- **The API key is passed on the command line** (`-K`), which means it
  appears in shell history and in `ps` output. For production use,
  source the key from a file or environment variable instead.

## Disclaimer

This script is supplied as a demonstration of how to access the Cato API
with Python. It is not an official Cato release and is provided with no
guarantees of support. Error handling is restricted to the bare minimum
required for the script to work with the API, and may not be sufficient
for production environments.
