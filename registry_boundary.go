package main

import "fmt"

// This is a recorded stopping policy, not an independent cohort census. It
// assumes the registry continues in descending registration-date order after
// the saved boundary. Resume rechecks every saved prefix row and both controls.
type RegistryBoundaryProof struct {
	Version         int     `json:"version"`
	From            string  `json:"registered_from"`
	BoundaryPage    int     `json:"boundary_page"`
	BoundaryDate    string  `json:"first_older_date"`
	BoundaryListing Receipt `json:"boundary_listing"`
	EndListing      Receipt `json:"end_listing"`
}

const registryBoundaryScope = "registry_prefix_descending_registration_range"

func descendingBoundary(rows []Listing, previous, from string) (last, older string, err error) {
	last = previous
	for _, row := range rows {
		if last != "" && row.Date > last {
			return last, "", fmt.Errorf("registration_date_order_increased:%s:%s", last, row.Date)
		}
		last = row.Date
		if older == "" && row.Date < from {
			older = row.Date
		}
	}
	return last, older, nil
}

func (s *Store) validateBoundaryProof(prior Summary, c Court, cfg Config) (ListingPage, error) {
	p := prior.BoundaryProof
	if p == nil || prior.CohortProof != nil || p.Version != 1 || p.From != cfg.From ||
		p.BoundaryPage != prior.PagesFetched || p.BoundaryPage < 1 || p.BoundaryDate == "" || p.BoundaryDate >= cfg.From ||
		prior.Scope != registryBoundaryScope || prior.RegistryPagesSkipped != prior.Pages-prior.PagesFetched {
		return ListingPage{}, fmt.Errorf("registry_boundary_proof_invalid")
	}
	boundary, err := s.cohortPage(p.BoundaryListing, c)
	if err != nil || identity(boundary, c) != nil {
		return ListingPage{}, fmt.Errorf("registry_boundary_body_invalid")
	}
	lp, err := parseRegistry(boundary, c)
	if err != nil || lp.Total != *prior.StartTotal {
		return ListingPage{}, fmt.Errorf("registry_boundary_listing_invalid")
	}
	_, older, err := descendingBoundary(lp.Rows, "", cfg.From)
	if err != nil || older != p.BoundaryDate {
		return ListingPage{}, fmt.Errorf("registry_boundary_date_invalid")
	}
	ending, err := s.cohortPage(p.EndListing, c)
	if err != nil || identity(ending, c) != nil {
		return ListingPage{}, fmt.Errorf("registry_boundary_ending_body_invalid")
	}
	return parseRegistry(ending, c)
}
