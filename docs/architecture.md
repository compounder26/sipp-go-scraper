# Architecture

```mermaid
sequenceDiagram
    actor Operator
    participant Collector as Go collector
    participant Policy as HTTP policy and host gate
    participant Court as SIPP public site
    participant Archive as Local evidence archive
    participant Export as Offline SQLite tools

    Operator->>Collector: Supply inventory, court, and registration bounds
    Collector->>Archive: Record scope and acquire writer lock
    Collector->>Policy: Request public listing
    Policy->>Court: Read robots policy
    Court-->>Policy: Policy or access status
    alt Policy permits the request
        Policy->>Court: Request listing or advertised case page
        Court-->>Policy: HTTP response
        Policy->>Archive: Store response body and request receipt
        Collector->>Archive: Validate identity and write coverage checkpoint
    else Policy is unresolved or denies the request
        Collector->>Archive: Record coverage gap
    end
    Operator->>Export: Supply stopped archive
    Export->>Archive: Read and verify saved responses
    Export-->>Operator: SQLite output and validation report
```

| Path | Purpose |
| --- | --- |
| `main.go` | Inventory selection, collection scope, and archive lock |
| `http.go` | Robots checks, host pacing, redirects, rate-limit handling, and request receipts |
| `collect.go`, `registry.go`, `parse.go` | Court and case identity, date filters, pagination, and advertised page discovery |
| `store.go`, `resume.go` | Content-addressed evidence and verified resume |
| `cmd/sipp-sqlite/`, `internal/offline/` | Local Go ingestion, snapshots, and completion verification |
| `research/scripts/` | Python archive parsing, typed export, and validation |
| `research/reference/` | Institutional covariates, field dictionary, and header-only schema reference |

The archive stores retrieved content, request status, timestamps, identity checks, and scope evidence. A response can prove that a page was observed even when some features remain unknown. A filed case can acquire new records after any observation. Historical dates parsed from later captures therefore require a separate availability assessment before use in a landmark model.
