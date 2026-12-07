package offline

import (
	"container/list"
	"errors"
	"path/filepath"
	"strings"
	"sync"
)

// Normalizer owns an optional bounded cache for one ingestion run. Its source
// archives must remain stopped and immutable for its lifetime. It is safe for
// concurrent workers; no cache state is shared with another Normalizer.
type Normalizer struct {
	objects *objectCache
}

// NewNormalizer creates a run-local cache of verified bodies and parsed HTML.
// A nonpositive cacheBytes disables caching, as does standalone NormalizeCase.
func NewNormalizer(cacheBytes int) *Normalizer {
	n := &Normalizer{}
	if cacheBytes > 0 {
		n.objects = &objectCache{
			limit:   cacheBytes,
			index:   make(map[objectLogicalKey]*list.Element),
			pending: make(map[objectLogicalKey]*objectFlight),
		}
	}
	return n
}

// ObjectCacheStats describes retained memory and work avoided during one run.
// Bytes conservatively includes bodies, parsed tables, keys and entry overhead.
type ObjectCacheStats struct {
	Hits, Misses, Loads, Evictions uint64
	Entries, Bytes, LimitBytes     int
}

func (n *Normalizer) CacheStats() ObjectCacheStats {
	if n == nil || n.objects == nil {
		return ObjectCacheStats{}
	}
	c := n.objects
	c.mu.Lock()
	defer c.mu.Unlock()
	return ObjectCacheStats{c.hits, c.misses, c.loads, c.evictions, len(c.index), c.bytes, c.limit}
}

type objectLogicalKey struct {
	root, path string
}

// Include both the full logical path and the validated actual handle path.
// A new logical path never borrows verification from a matching claimed SHA or
// from an alias of another path. The logical index only addresses retained keys.
type objectCacheKey struct {
	logical objectLogicalKey
	actual  string
}

type verifiedObject struct {
	raw    []byte
	sha    string
	parsed parsedTables
	actual string
}

type objectEntry struct {
	key   objectCacheKey
	body  *verifiedObject
	bytes int
}

type objectFlight struct {
	done       chan struct{}
	body       *verifiedObject
	err        error
	panicValue any
}

type objectCache struct {
	mu                             sync.Mutex
	limit, bytes                   int
	index                          map[objectLogicalKey]*list.Element
	lru                            list.List
	pending                        map[objectLogicalKey]*objectFlight
	hits, misses, loads, evictions uint64
}

func loadObject(receipt Row, root string) (*verifiedObject, error) {
	raw, actual, err := readBodyResolved(receipt, root)
	if err != nil {
		return nil, err
	}
	return &verifiedObject{raw: raw, sha: Digest(raw), actual: actual}, nil
}

func (n *Normalizer) verifiedObject(receipt Row, root string) (*verifiedObject, error) {
	if n == nil || n.objects == nil {
		body, err := loadObject(receipt, root)
		if err != nil {
			return nil, err
		}
		if err := checkBodyReceipt(receipt, len(body.raw), body.sha); err != nil {
			return nil, err
		}
		body.parsed = parseHTML(body.raw)
		return body, nil
	}
	if !truth(receipt["body_gzip"]) {
		return nil, errors.New("body_receipt_missing")
	}
	logical := pyStr(receipt["body_gzip"])
	if !filepath.IsAbs(logical) {
		logical = filepath.Join(root, logical)
	}
	key := objectLogicalKey{root: root, path: logical}
	c := n.objects
	c.mu.Lock()
	if element := c.index[key]; element != nil {
		c.hits++
		c.lru.MoveToFront(element)
		body := element.Value.(*objectEntry).body
		c.mu.Unlock()
		if err := checkBodyReceipt(receipt, len(body.raw), body.sha); err != nil {
			return nil, err
		}
		return body, nil
	}
	c.misses++
	if flight := c.pending[key]; flight != nil {
		c.mu.Unlock()
		<-flight.done
		if flight.panicValue != nil {
			panic(flight.panicValue)
		}
		if flight.err != nil {
			return nil, flight.err
		}
		if err := checkBodyReceipt(receipt, len(flight.body.raw), flight.body.sha); err != nil {
			return nil, err
		}
		// A valid waiter can admit an object whose first receipt had bad claims.
		c.mu.Lock()
		c.retain(key, flight.body)
		c.mu.Unlock()
		return flight.body, nil
	}
	flight := &objectFlight{done: make(chan struct{})}
	c.pending[key] = flight
	c.loads++
	c.mu.Unlock()

	body, err := c.loadObject(key, flight, receipt, root)
	var claimErr error
	if err == nil {
		claimErr = checkBodyReceipt(receipt, len(body.raw), body.sha)
		// Parsed tables contain no receipt dates or case identities. Event rows
		// and all observation/registration guards are rebuilt for every use.
	}
	c.mu.Lock()
	flight.body, flight.err = body, err
	if err == nil && claimErr == nil {
		c.retain(key, body)
	}
	delete(c.pending, key)
	close(flight.done)
	c.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if claimErr != nil {
		return nil, claimErr
	}
	return body, nil
}

// This cleanup runs without c.mu held. A failed or panicking load must never
// leave an unclosed flight, which would strand concurrent workers indefinitely.
func (c *objectCache) loadObject(key objectLogicalKey, flight *objectFlight, receipt Row, root string) (body *verifiedObject, err error) {
	defer func() {
		if value := recover(); value != nil {
			c.mu.Lock()
			flight.panicValue = value
			delete(c.pending, key)
			close(flight.done)
			c.mu.Unlock()
			panic(value)
		}
	}()
	body, err = loadObject(receipt, root)
	if err == nil {
		body.parsed = parseHTML(body.raw)
		compactParsedTables(&body.parsed)
	}
	return body, err
}

// textValue may return a small substring of a large whitespace-heavy token.
// Give cached strings exact backing storage so byte accounting measures all
// retained text, rather than just the visible substring lengths.
func compactParsedTables(parsed *parsedTables) {
	parsed.content = strings.Clone(parsed.content)
	for i, heading := range parsed.headings {
		if s, ok := heading.(string); ok {
			parsed.headings[i] = strings.Clone(s)
		}
	}
	for _, table := range parsed.tables {
		for _, row := range table {
			for i, cell := range row {
				row[i] = strings.Clone(cell)
			}
		}
	}
}

// retain requires c.mu. Eviction also deletes the logical index, so new paths
// and failed receipts cannot accumulate in an unbounded auxiliary map.
func (c *objectCache) retain(logical objectLogicalKey, body *verifiedObject) {
	if element := c.index[logical]; element != nil {
		c.lru.MoveToFront(element)
		return
	}
	size := objectBytes(logical, body)
	if size > c.limit {
		return
	}
	for c.bytes > c.limit-size {
		element := c.lru.Back()
		entry := element.Value.(*objectEntry)
		delete(c.index, entry.key.logical)
		c.lru.Remove(element)
		c.bytes -= entry.bytes
		c.evictions++
	}
	entry := &objectEntry{key: objectCacheKey{logical: logical, actual: body.actual}, body: body, bytes: size}
	c.index[logical] = c.lru.PushFront(entry)
	c.bytes += size
}

func objectBytes(key objectLogicalKey, body *verifiedObject) int {
	// Conservatively budget map buckets, LRU linkage, structs and string/slice
	// headers as well as backing storage; shared strings may be counted twice.
	size := 1024 + len(key.root) + len(key.path) + len(body.actual) + len(body.sha) + cap(body.raw)
	size += cap(body.parsed.tables)*24 + cap(body.parsed.headings)*16 + len(body.parsed.content)
	for _, heading := range body.parsed.headings {
		if s, ok := heading.(string); ok {
			size += len(s)
		}
	}
	for _, table := range body.parsed.tables {
		size += cap(table) * 24
		for _, row := range table {
			size += cap(row) * 16
			for _, cell := range row {
				size += len(cell)
			}
		}
	}
	return size
}
