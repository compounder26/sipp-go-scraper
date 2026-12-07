package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func parseRegistry(p Page, c Court) (ListingPage, error) {
	lp, err := parseListing(p, c, "0001-01-01", "9999-12-31")
	lp.Registry = true
	for i := range lp.Rows {
		lp.Rows[i].Registry = true
	}
	return lp, err
}

// These are filter compatibility failures, not evidence that a registry or
// its case routes are accessible. Each fallback request still checks policy,
// identity, HTTP status, page geometry and the final registry count.
func filterCompatibilityFailure(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	for _, marker := range []string{"registration_filter", "filtered_pagination", "filter_boundary:", "filter_boundary_count", "filter_boundary_repeated", "filter_control:http_500", "filter_control:http_404", "filter_control:unsupported_url", "filter_control:robots_disallowed"} {
		if strings.Contains(s, marker) {
			return true
		}
	}
	return false
}

func discover(ctx context.Context, e *Engine, c Court, store *Store) (*Discovery, error) {
	registry := e.cfg.RegistryOnly || c.ListingMode == "registry"
	if e.cfg.RegistryFallback {
		var prior Summary
		b, _ := os.ReadFile(filepath.Join(store.Dir, "latest_summary.json"))
		if json.Unmarshal(b, &prior) == nil && prior.Name == c.Name && prior.Endpoint == c.URL &&
			(prior.Scope == "full_registry_locally_selected_registration_range" || filterCompatibilityFailure(fmt.Errorf("%s", prior.Error)) || strings.HasPrefix(prior.Error, "filter_control:http_403")) {
			registry = true
		}
	}
	if registry {
		return discoverRegistry(ctx, e, c, store)
	}
	d, err := discoverFiltered(ctx, e, c, store)
	if e.cfg.RegistryFallback && ctx.Err() == nil && filterCompatibilityFailure(err) {
		return discoverRegistry(ctx, e, c, store)
	}
	return d, err
}

func discoverRegistry(ctx context.Context, e *Engine, c Court, store *Store) (*Discovery, error) {
	s := e.session(store)
	if c.RouteBase != "" && c.RouteBase != c.URL {
		return nil, fmt.Errorf("invalid_recovery_route_base")
	}
	s.routeBase = c.RouteBase
	home, err := s.fetch(ctx, "GET", c.URL, nil, "registry_homepage")
	if err != nil {
		return nil, err
	}
	if err = identity(home, c); err != nil {
		return nil, err
	}
	first, err := parseRegistry(home, c)
	if err != nil {
		return nil, err
	}
	first.Number = 1
	size := len(first.Rows)
	if size == 0 {
		size = 20
	}
	if first.Total < len(first.Rows) {
		return nil, fmt.Errorf("registry_total_smaller_than_first_page")
	}
	pages := max(1, (first.Total+size-1)/size)
	d := &Discovery{Registry: true, Session: s, Home: home, First: first, Pages: pages, Size: size}
	if pages > 1 && !e.cfg.StopBeforeFrom {
		if first.Prefix == "" {
			return nil, fmt.Errorf("registry_pagination_route_not_observed")
		}
		p, err := s.fetch(ctx, "GET", fmt.Sprintf("%s%d%s", first.Prefix, pages, first.Suffix), nil, "registry_boundary_last_page")
		if err != nil {
			return nil, err
		}
		tail, err := parseRegistry(p, c)
		if err != nil {
			return nil, err
		}
		if tail.Total != first.Total || len(tail.Rows) != first.Total-(pages-1)*size {
			return nil, fmt.Errorf("registry_boundary_count_or_page_size_mismatch")
		}
		seen := map[string]bool{}
		for _, r := range first.Rows {
			seen[r.ID] = true
		}
		for _, r := range tail.Rows {
			if seen[r.ID] {
				return nil, fmt.Errorf("registry_boundary_repeated_first_page")
			}
		}
		tail.Number = pages
		d.Last = &tail
	}
	return d, nil
}
