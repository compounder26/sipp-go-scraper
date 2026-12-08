package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestInventoryRejectsUserInfoBeforeWritingScope(t *testing.T) {
	public := Court{Name: "Example", Status: "identity_verified_public_listing", URL: "https://example.invalid/"}
	if _, _, err := selectCourts([]byte(jsonString([]Court{public})), Config{All: true}); err != nil {
		t.Fatal(err)
	}

	credentialURL := "https://fixture-user:fixture-password@example.invalid/"
	tests := []Court{
		{URL: credentialURL},
		{RouteBase: credentialURL},
		{IdentityBinding: &CourtIdentityBinding{Endpoint: credentialURL}},
		{IdentityBinding: &CourtIdentityBinding{Sources: []IdentitySource{{URL: credentialURL}}}},
	}
	for _, excluded := range tests {
		payload, err := json.Marshal([]Court{public, excluded})
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = selectCourts(payload, Config{All: true})
		if err == nil || !strings.Contains(err.Error(), "must not contain credentials") ||
			strings.Contains(err.Error(), "fixture-password") {
			t.Fatal("inventory should reject URL credentials without logging them")
		}
	}
}
