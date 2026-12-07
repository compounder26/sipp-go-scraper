package offline

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/compounder26/sipp-go-scraper/internal/nativesqlite"
)

// This is a reusable parser checkpoint, never a completion certificate. Every
// use still reads/verifies gzip, actual SHA/length, receipt claims/status/time,
// containment and response guards. Case identity, scope and SQLite checks run
// anew. No filename, mtime, receipt hash, database generation or cursor is trusted
// as a substitute for those checks. Only native successful parser facts persist.
type completionMainFacts struct {
	Numbers    map[string]bool
	Advertised map[string]bool
	Unresolved bool
}

type completionMainCache struct {
	mu           sync.Mutex
	db           *nativesqlite.DB
	version      string
	hits, misses int
}

const completionCacheApplicationID = 1397313603

func openCompletionMainCache(path string) (*completionMainCache, error) {
	// The exact executable supplies parser/Unicode/URL semantics. A new build
	// invalidates old facts without claiming any old case has been verified.
	executable, err := os.Executable()
	if err != nil {
		return nil, err
	}
	f, err := os.Open(executable)
	if err != nil {
		return nil, err
	}
	h := sha256.New()
	_, err = io.Copy(h, f)
	f.Close()
	if err != nil {
		return nil, err
	}
	if info, e := os.Stat(path); e == nil && info.Size() > 0 {
		// Inspect the committed header without opening SQLite read-only: a hot
		// rollback journal after a hard stop must be recovered by the writer.
		file, e := os.Open(path)
		if e != nil {
			return nil, e
		}
		header := make([]byte, 72)
		_, e = io.ReadFull(file, header)
		file.Close()
		if e != nil {
			return nil, e
		}
		if string(header[:16]) != "SQLite format 3\x00" || binary.BigEndian.Uint32(header[68:72]) != completionCacheApplicationID {
			return nil, errors.New("completion cache is not a parser checkpoint")
		}
	} else if e != nil && !os.IsNotExist(e) {
		return nil, e
	}
	db, err := nativesqlite.Open(path, false)
	if err != nil {
		return nil, err
	}
	err = db.Script(`PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
		PRAGMA cache_size=-8192; PRAGMA application_id=1397313603;
		CREATE TABLE IF NOT EXISTS main_facts(version TEXT, body_sha TEXT, base_url TEXT, facts TEXT, facts_sha TEXT,
		PRIMARY KEY(version,body_sha,base_url)); BEGIN IMMEDIATE;`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &completionMainCache{db: db, version: "native-main-v1:" + hex.EncodeToString(h.Sum(nil))}, nil
}

func (c *completionMainCache) get(sha, base string) (*completionMainFacts, error) {
	if c == nil {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	rows, err := c.db.Query("SELECT facts,facts_sha FROM main_facts WHERE version=? AND body_sha=? AND base_url=?", c.version, sha, base)
	if err != nil {
		return nil, err
	}
	if len(rows) == 1 {
		raw := []byte(stringValue(rows[0][0]))
		var facts completionMainFacts
		if Digest(raw) == stringValue(rows[0][1]) && json.Unmarshal(raw, &facts) == nil && facts.Numbers != nil && facts.Advertised != nil {
			c.hits++
			return &facts, nil
		}
	}
	c.misses++
	return nil, nil
}

func (c *completionMainCache) put(sha, base string, facts completionMainFacts) error {
	if c == nil {
		return nil
	}
	raw, err := json.Marshal(facts)
	if err != nil {
		return err
	}
	// Large exceptional contexts are deliberately not retained on disk.
	if len(raw) > 64<<10 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.db.Exec("INSERT OR REPLACE INTO main_facts(version,body_sha,base_url,facts,facts_sha) VALUES(?,?,?,?,?)", c.version, sha, base, string(raw), Digest(raw))
}

func (c *completionMainCache) commit() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.db.Script("COMMIT; BEGIN IMMEDIATE;")
}

func (c *completionMainCache) stats() Row {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return Row{"parser_cache_hits": c.hits, "parser_cache_misses": c.misses}
}

func (c *completionMainCache) close() error {
	if c == nil {
		return nil
	}
	err := c.db.Script("COMMIT;")
	closed := c.db.Close()
	if err != nil {
		return err
	}
	return closed
}
