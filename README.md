# SIPP Go scraper

A Go collector for public Indonesian court case listings and advertised case pages. The collector records request and coverage evidence so that incomplete observations remain visible. The offline tools turn stopped archives into typed SQLite tables for research.

## Clone, build and test

You need Go 1.25 or newer. The collector and its local fixture tests use Go. The native SQLite command currently requires Windows x64. Python 3.12 or newer and the pinned Python dependencies are needed for the Python export and validation tools.

```sh
git clone https://github.com/compounder26/sipp-go-scraper.git
cd sipp-go-scraper
go build .
go test ./...
go vet . ./cmd/... ./internal/offline/...
go vet -unsafeptr=false ./internal/nativesqlite
```

Go HTTP tests use loopback servers. The Windows SQLite bindings convert pointers returned by the system DLL, which the `unsafeptr` analyzer flags. The second vet command runs the remaining analyzers for that package. The Python integration test builds and validates a synthetic archive in a temporary directory. On a machine with `.exe` suffixes, run `sipp-go-scraper.exe` after building.

Set up Python for offline export and validation:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r research/scripts/requirements.txt
.\.venv\Scripts\python.exe -m unittest discover -s research/scripts -p 'test_sipp_*.py'
```

On macOS and Linux, create the environment with `python3.12 -m venv .venv`
and use `.venv/bin/python`. In the export examples below, use that environment's
interpreter for `python`.

## Plan a collection

An inventory entry identifies an institution and an independently verified public listings URL. Use `inventory.example.json` to see the required fields. The example uses a reserved domain. `--plan` validates the scope and writes a manifest without contacting any court.

Keep the working inventory outside the clone or name it
`inventory.local.json`. The collector requires public endpoints and rejects
embedded URL credentials before it writes a plan or coverage manifest.

```sh
go run . --inventory inventory.example.json --output archive/plan-example --from 2026-01-01 --to 2026-01-31 --all --plan
```

For an authorized collection, supply your reviewed inventory and select a court using its exact name with `--court`. Registration bounds are inclusive. Use `--listing-only` for listings, `--profile survival` for outcomes, or `--profile process` for advertised costs, history, hearing schedules and appointments. The survival profile is the default. See `go run . --help` for the complete options.

The collector checks robots rules, uses a descriptive user agent, and honors `Retry-After`. Defaults allow one active request per hostname and space request starts by at least one second. Access denials, unresolved robots policies, authentication pages, and verification challenges leave a gap. Rerun a stopped collection with the same scope and archive to reuse verified evidence. One writer owns each archive. Exit status `0` means the selected scope completed, `2` reports coverage gaps, and `1` reports an operational error.

## Work with saved archives

The SQLite workflow works with stopped archives you are authorized to process. Use the same database path for both export steps.

```sh
python research/scripts/export_sipp_process_tables.py --archive archive/collection --database archive/research.sqlite --no-csv
python research/scripts/sipp_clean_case_export.py --archive archive/collection --database archive/research.sqlite
python research/scripts/validate_clean_sipp_sqlite.py archive/research.sqlite
python research/scripts/verify_sipp_process_completion.py --base archive/collection --database archive/research.sqlite --verify-objects
```

`go run ./cmd/sipp-sqlite --help` describes the optional native offline implementation. The bundled reference files contain institutional covariates and field definitions. Keep fetched bodies, case records, archives, and case-level exports in your separately managed data storage.

## Architecture and research

See the [UML sequence and source map](docs/architecture.md) for the network, storage, and export boundaries. Related study code and aggregate filing counts are available in the [companion study repository](https://github.com/compounder26/indonesian-court-survival).

The [MIT license](LICENSE) covers the application source and documentation. Source court records and external reference data remain subject to their own terms.
