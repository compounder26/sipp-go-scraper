package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestHostlessSIPPRoutesStayOnObservedOrigin(t *testing.T) {
	base := "http://sipp.court.go.id/"
	for _, route := range []string{"search/OPAQUE==", "list_perkara/search_detail", "list_perkara/search_detail/page/2/OPAQUE==/key", "show_detil/OPAQUE==", "show_riwayat_perkara/OPAQUE==", "index.php/detil_perkara"} {
		ref := "https:/" + route
		if got := absolute(base, ref); got != base+route {
			t.Fatalf("hostless path not preserved on origin: %s => %s", ref, got)
		}
	}
	withUserInfo := url.URL{Scheme: "https", Host: "example.invalid", Path: "/search/T", User: url.UserPassword("fixture", "placeholder")}
	for _, ref := range []string{"https://other.go.id/search/T", "https:/unrelated/T", "https:search/T", withUserInfo.String()} {
		if got := absolute(base, ref); got != ref {
			t.Fatalf("unrelated destination was rewritten: %s => %s", ref, got)
		}
	}
}

func TestHostlessRoutesPassFilterPaginationAndDetailChecks(t *testing.T) {
	f, _ := fakeServer(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder := httptest.NewRecorder()
		f.serve(recorder, r)
		for name, values := range recorder.Header() {
			for _, value := range values {
				w.Header().Add(name, strings.ReplaceAll(value, f.origin, "https:"))
			}
		}
		w.WriteHeader(recorder.Code)
		w.Write([]byte(strings.ReplaceAll(recorder.Body.String(), f.origin, "https:")))
	}))
	t.Cleanup(server.Close)
	f.origin = server.URL
	report, _ := testRun(t, server, t.TempDir(), "hostless")
	if report["complete_case_details"] != 3 || report["complete_selected_scope"] != true || report["failed_case_jobs"] != 0 {
		t.Fatalf("hostless paths failed semantic checks: %s", jsonString(report))
	}
}

func TestScopedApplicationPrefixLeavesOtherDestinationsAlone(t *testing.T) {
	base := "https://court.go.id/sipp/"
	for _, route := range []string{"search/T", "list_perkara/page/2/T", "show_detil/T", "index.php/detil_perkara"} {
		if got := scopedPublicRoute(base, "https://court.go.id/"+route); got != base+route {
			t.Fatal(got)
		}
	}
	for _, raw := range []string{base + "search/T", "https://other.go.id/search/T", "https://court.go.id/robots.txt", "http://court.go.id/search/T", "https://court.go.id/login"} {
		if got := scopedPublicRoute(base, raw); got != raw {
			t.Fatalf("unrelated route changed: %s", got)
		}
	}
	if got := scopedPublicRoute(base, "https://court.go.id/show_detil/Ab%2FC%2b=="); got != base+"show_detil/Ab%2FC%2b==" {
		t.Fatalf("opaque escaped token changed: %s", got)
	}
}

func TestAuditedPrefixBindingCollectsAndChecksRedirects(t *testing.T) {
	f, _ := fakeServer(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/robots.txt" {
			if !strings.HasPrefix(r.URL.Path, "/sipp/") {
				http.NotFound(w, r)
				return
			}
			r.URL.Path = strings.TrimPrefix(r.URL.Path, "/sipp")
		}
		f.serve(w, r)
	}))
	t.Cleanup(server.Close)
	f.origin = server.URL
	dir := t.TempDir()
	e := newEngine(testConfig(dir))
	e.allowLocal = true
	defer e.transport.CloseIdleConnections()
	base := server.URL + "/sipp/"
	report, err := run(context.Background(), e, []Court{{Name: "PENGADILAN AGAMA TEST", URL: base, RouteBase: base}}, dir, "prefix")
	if err != nil || report["complete_case_details"] != 3 || report["complete_selected_scope"] != true {
		t.Fatalf("scoped prefix failed: %v %s", err, jsonString(report))
	}
}
