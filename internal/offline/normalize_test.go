package offline

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func fixtureTable(rows ...[]string) string {
	var b strings.Builder
	b.WriteString("<table>")
	for _, r := range rows {
		b.WriteString("<tr>")
		for _, c := range r {
			b.WriteString("<td>")
			b.WriteString(c)
			b.WriteString("</td>")
		}
		b.WriteString("</tr>")
	}
	b.WriteString("</table>")
	return b.String()
}

func TestPythonJSONIdentityEscapes(t *testing.T) {
	v := Row{"z": "é😀<>&\u2028", "a": []any{nil, "\x00\n", 1, true}}
	if got, want := PythonJSON(v, true), `{"a": [null, "\u0000\n", 1, true], "z": "\u00e9\ud83d\ude00<>&\u2028"}`; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	if got, want := PythonJSON(v, false), "{\"a\": [null, \"\\u0000\\n\", 1, true], \"z\": \"é😀<>&\u2028\"}"; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	if got := PythonJSON([]string{}, true); got != "[]" {
		t.Fatalf("empty flags = %s", got)
	}
}

func TestDateAndMoneyBoundaries(t *testing.T) {
	for _, c := range []struct {
		in   string
		want any
	}{{"2026-01-10", "2026-01-09T17:00:00.000000+00:00"}, {"2026-01-10T00:30:22.1234567+07:00", "2026-01-09T17:30:22.123456+00:00"}, {"2026-01-10 00:30:22", "2026-01-09T17:30:22.000000+00:00"}, {"2026-02-30", nil}, {"bad", nil}} {
		if got := Instant(c.in); got != c.want {
			t.Errorf("Instant(%q) = %v want %v", c.in, got, c.want)
		}
	}
	for _, c := range []struct {
		in   string
		want any
	}{{"Rp. 350.000", int64(350000)}, {"Rp7.500,00", int64(7500)}, {"Rp 7.500,25", nil}, {"Rp0", int64(0)}, {"", nil}, {"-", nil}, {"Disamarkan", nil}, {"-2.500", int64(-2500)}} {
		if got := rupiah(c.in); got != c.want {
			t.Errorf("rupiah(%q) = %#v want %#v", c.in, got, c.want)
		}
	}
	if got := dates("31 Feb 2026; 1 Januari 2026; 2026-01-01; 2 Jan 2026"); !reflect.DeepEqual(got, []string{"2026-01-01", "2026-01-02"}) {
		t.Fatalf("dates = %#v", got)
	}
}

func TestLeafTablesAndIdenticalJudgeSeats(t *testing.T) {
	judges := fixtureTable([]string{"Tanggal Penetapan", "Nama Hakim/Majelis Hakim", "Posisi", "Aktif"}, []string{"1 Jan 2026", "Hidden", "Hakim Ketua", "Ya"}, []string{"1 Jan 2026", "Hidden", "Hakim Anggota", "Ya"}, []string{"1 Jan 2026", "Hidden", "Hakim Anggota", "Ya"})
	raw := []byte("<table><tr><td>Roster</td><td>" + judges + "</td></tr></table>")
	rows := ParseFragment("show_penetapan", raw, "2026-01-10")
	if len(rows) != 3 {
		t.Fatalf("judge seats = %d", len(rows))
	}
	for i, r := range rows {
		if r.Row["seat_ordinal"] != i+1 {
			t.Fatalf("seat ordinal = %v", r.Row)
		}
	}
	if rows[1].Row["role"] != "member" || rows[2].Row["role"] != "member" {
		t.Fatal("identical members were lost")
	}
}

func TestHTMLParserTextAndRawElementRules(t *testing.T) {
	raw := []byte("<!-- 1 Jan 2026 --><script>one &amp; <table></script><style>two &amp;</style><textarea>" + fixtureTable([]string{"Tanggal Putusan", "2 Jan 2026"}) + "</textarea>")
	tables := parseHTML(raw)
	if len(tables.tables) != 1 {
		t.Fatalf("textarea table = %#v", tables.tables)
	}
	if tables.content != "one &amp; <table> two &amp; Tanggal Putusan 2 Jan 2026" {
		t.Fatalf("HTML text = %q", tables.content)
	}
	rows := parseFragment("show_putusan", tables, nil)
	if len(rows) != 1 || rows[0].Row["decision_date"] != "2026-01-02" {
		t.Fatalf("rows = %#v", rows)
	}
}

func TestMultipleLedgerHeadingCannotLeakFromTransaction(t *testing.T) {
	header := []string{"No", "Tanggal Transaksi", "Uraian", "Pemasukan", "Pengeluaran", "Saldo"}
	first := fixtureTable(header, []string{"1", "1 Jan 2026", "Biaya Tingkat Banding", "Rp100.000", "", "Rp100.000"})
	second := fixtureTable(header, []string{"1", "2 Jan 2026", "Tambahan Panjar", "Rp0", "Disamarkan", "Rp100.000"})
	third := fixtureTable(header, []string{"1", "3 Jan 2026", "Biaya kasasi", "", "Rp5.000,00", "Rp95.000"})
	raw := []byte("<table><tr><td><b>BIAYA TINGKAT PERTAMA</b>" + first + second + "<b>Biaya Perkara Tingkat Kasasi:</b>" + third + "</td></tr></table>")
	rows := ParseFragment("show_biaya_perkara", raw, nil)
	if len(rows) != 3 {
		t.Fatalf("cost rows = %d", len(rows))
	}
	for i, want := range []string{"first_instance", "unknown", "cassation"} {
		if rows[i].Row["ledger_stage"] != want {
			t.Errorf("ledger %d = %v want %s", i, rows[i].Row, want)
		}
	}
	if rows[1].Row["income_idr"] != int64(0) || rows[1].Row["expense_idr"] != nil {
		t.Fatal("zero and hidden amount conflated")
	}
	flags := rows[1].Row["quality_flags"].([]string)
	if !reflect.DeepEqual(flags, []string{"ledger_stage_heading_missing_or_unrecognized", "expense_amount_unparsed"}) {
		t.Fatalf("flags = %#v", flags)
	}
}

func TestRichestNumberedTableAndDateRanges(t *testing.T) {
	short := fixtureTable([]string{"1", "2 Jan 2026", "09:00", "old"})
	rich := fixtureTable([]string{"1", "2 Jan 2026 sampai 3 Jan 2026", "09:00 s/d 10:30", "héaring"}, []string{"1", "12 Jan 2026", "9:15:00 s/d Selesai", "future"})
	rows := ParseFragment("show_jadwal_sidang", []byte(short+rich), "2026-01-10")
	if len(rows) != 2 || rows[0].Row["scheduled_date"] != nil || rows[0].Row["end_time"] != "10:30" {
		t.Fatalf("schedule = %#v", rows)
	}
	if got := rows[0].Row["quality_flags"]; !reflect.DeepEqual(got, []string{"schedule_date_missing_or_multiple", "date_range_requires_review"}) {
		t.Fatalf("date range flags = %#v", got)
	}
	if got := rows[1].Row["quality_flags"]; !reflect.DeepEqual(got, []string{"future_at_observation"}) {
		t.Fatalf("future flags = %#v", got)
	}
	if rows[1].Row["actual_date"] != nil {
		t.Fatal("invented actual hearing")
	}
}

type normalizationFixture struct {
	root, path string
	record     Row
}

func newNormalizationFixture(t *testing.T) normalizationFixture {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "cases"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "objects"), 0700); err != nil {
		t.Fatal(err)
	}
	number, court := "1/Pdt.G/2026/PN Fixture", "PENGADILAN NEGERI FIXTURE"
	id := digestString(court + "\x00" + number)
	listing := Row{"case_id": id, "case_number": number, "court_key": court, "register_date": "2026-01-01"}
	f := normalizationFixture{root: root, path: filepath.Join(root, "cases", id+".json"), record: Row{"listing": listing}}
	main := f.receipt(t, "<div>"+number+"</div><a href='#tabs2'>Costs</a><script>$('#tabs2').load('/show_biaya_perkara/token');$('#tabs3').load('/show_penetapan/token');</script>")
	f.record["detail"] = Row{"case_id": id, "case_number": number, "retrieved_utc": "2026-01-10T01:00:00Z", "detail_receipt": main, "fragments": []any{}}
	return f
}
func (f normalizationFixture) receipt(t *testing.T, body string) Row {
	t.Helper()
	sha := Digest([]byte(body))
	rel := "objects/" + sha + ".gz"
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	if _, err := w.Write([]byte(body)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, rel), b.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	return Row{"status": 200, "retrieved_utc": "2026-01-10T01:00:00Z", "decoded_body_sha256": sha, "decoded_bytes": len(body), "body_gzip": rel, "url": "https://example.invalid/test"}
}
func normalizeFixture(t *testing.T, f normalizationFixture) Normalized {
	t.Helper()
	raw, err := json.Marshal(f.record)
	if err != nil {
		t.Fatal(err)
	}
	n, err := NormalizeCase(f.path, raw, false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
func sourceByKind(n Normalized, kind string) Row {
	for _, s := range n.Sources {
		if s["kind"] == kind {
			return s
		}
	}
	return nil
}

func TestArchiveAdvertisedTabsAndEmptyStatuses(t *testing.T) {
	f := newNormalizationFixture(t)
	detail := obj(f.record["detail"])
	detail["fragments"] = []any{Row{"kind": "show_riwayat_perkara", "receipt": f.receipt(t, "")}, Row{"kind": "show_jadwal_sidang", "receipt": f.receipt(t, "<p>DATA TIDAK DITEMUKAN</p>")}, Row{"kind": "show_putusan", "receipt": f.receipt(t, "<p>Belum</p>")}}
	n := normalizeFixture(t, f)
	for kind, want := range map[string]string{"show_biaya_perkara": "not_collected", "show_riwayat_perkara": "empty_response", "show_jadwal_sidang": "no_data", "show_putusan": "no_parsed_rows", "show_penetapan": "not_advertised"} {
		if got := sourceByKind(n, kind)["status"]; got != want {
			t.Errorf("%s = %v want %s", kind, got, want)
		}
	}
}

func TestRepeatedIdenticalEventsHaveDistinctStableIdentity(t *testing.T) {
	f := newNormalizationFixture(t)
	body := fixtureTable([]string{"1", "2 Jan 2026", "Persidangan", "Pemeriksaan"}, []string{"1", "2 Jan 2026", "Persidangan", "Pemeriksaan"})
	obj(f.record["detail"])["fragments"] = []any{Row{"kind": "show_riwayat_perkara", "receipt": f.receipt(t, body)}}
	n := normalizeFixture(t, f)
	rows := n.Events["history_events"]
	if len(rows) != 2 {
		t.Fatalf("events = %d", len(rows))
	}
	if rows[0]["event_key"] == rows[1]["event_key"] || rows[0]["row_id"] == rows[1]["row_id"] {
		t.Fatal("identical occurrences collapsed")
	}
	n2 := normalizeFixture(t, f)
	if !reflect.DeepEqual(n, n2) {
		t.Fatal("normalization is not deterministic")
	}
	other := f
	other.path = filepath.Join(f.root, "cases", "copy.json")
	n3 := normalizeFixture(t, other)
	if rows[0]["event_key"] != n3.Events["history_events"][0]["event_key"] {
		t.Fatal("event key depends on input path")
	}
	if rows[0]["row_id"] == n3.Events["history_events"][0]["row_id"] {
		t.Fatal("provisional source identity omitted input path")
	}
}

func TestReceiptIntegrityAndDecisionGuard(t *testing.T) {
	f := newNormalizationFixture(t)
	bad := f.receipt(t, fixtureTable([]string{"1", "2 Jan 2026", "09:00", "Hearing"}))
	bad["decoded_bytes"] = 1
	obj(f.record["detail"])["fragments"] = []any{Row{"kind": "show_jadwal_sidang", "receipt": bad}, Row{"kind": "show_putusan", "receipt": f.receipt(t, fixtureTable([]string{"Tanggal Putusan", "31 Des 2025; 9 Jan 2026; 11 Jan 2026"}))}}
	n := normalizeFixture(t, f)
	if s := sourceByKind(n, "show_jadwal_sidang"); s["status"] != "integrity_error" || s["quality_flags"] != `["body_length_mismatch"]` {
		t.Fatalf("integrity source = %#v", s)
	}
	if len(n.Quality) != 1 || n.Quality[0]["code"] != "fragment_validation_failed" {
		t.Fatalf("quality = %#v", n.Quality)
	}
	rows := n.Events["decision_dates"]
	if len(rows) != 3 {
		t.Fatalf("decisions = %#v", rows)
	}
	for i, want := range []int{0, 1, 0} {
		if rows[i]["eligible_date"] != want {
			t.Errorf("eligibility %d = %v", i, rows[i])
		}
	}
	if _, _, err := verifyBody(Row{"body_gzip": "../outside.gz"}, f.root); err == nil || err.Error() != "body_path_outside_source_root" {
		t.Fatalf("traversal err = %v", err)
	}
	valid := f.receipt(t, "hash test")
	valid["decoded_body_sha256"] = "wrong"
	if _, _, err := verifyBody(valid, f.root); err == nil || err.Error() != "body_hash_mismatch" {
		t.Fatalf("hash err = %v", err)
	}
}

func TestUnverifiedLiveIsQualityOnly(t *testing.T) {
	n, err := NormalizeCase(filepath.Join(t.TempDir(), "live.json"), []byte(`{"case_id":"unverified","identity_verified":false}`), true)
	if err != nil {
		t.Fatal(err)
	}
	if n.Case != nil || n.CaseID != "" || len(n.Sources) != 0 || len(n.Quality) != 1 {
		t.Fatalf("unverified live = %#v", n)
	}
}

func TestMissingBodyErrorUsesPythonPathRepr(t *testing.T) {
	f := newNormalizationFixture(t)
	receipt := Row{"body_gzip": "objects/missing.gz"}
	_, _, err := verifyBody(receipt, f.root)
	want := "[Errno 2] No such file or directory: " + pythonRepr(filepath.Join(f.root, "objects", "missing.gz"))
	if err == nil || err.Error() != want {
		t.Fatalf("missing body error = %v; want %q", err, want)
	}
	if got, want := pythonRepr(`C:\fixture\missing.gz`), `'C:\\fixture\\missing.gz'`; got != want {
		t.Fatalf("Windows path repr = %q want %q", got, want)
	}
}

func TestGzipEmptyConcatenatedPaddedAndCorruptMembers(t *testing.T) {
	compress := func(s string) []byte {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		_, _ = w.Write([]byte(s))
		_ = w.Close()
		return b.Bytes()
	}
	for _, c := range []struct {
		input []byte
		want  string
	}{{nil, ""}, {compress(""), ""}, {append(append(compress("one"), 0, 0, 0), compress("two")...), "onetwo"}, {append(compress("body"), make([]byte, 20)...), "body"}} {
		raw, err := decodeGzip(c.input)
		if err != nil || string(raw) != c.want {
			t.Fatalf("decode = %q %v; want %q", raw, err, c.want)
		}
	}
	badCRC := compress("body")
	badCRC[len(badCRC)-8] ^= 1
	if _, err := decodeGzip(badCRC); err == nil || err.Error() != "CRC check failed" {
		t.Fatalf("CRC = %v", err)
	}
	badSize := compress("body")
	badSize[len(badSize)-4] ^= 1
	if _, err := decodeGzip(badSize); err == nil || err.Error() != "Incorrect length of data produced" {
		t.Fatalf("size = %v", err)
	}
}

func TestUTF8BOMDecode(t *testing.T) {
	f := newNormalizationFixture(t)
	raw, err := json.Marshal(f.record)
	if err != nil {
		t.Fatal(err)
	}
	want, err := NormalizeCase(f.path, raw, false)
	if err != nil {
		t.Fatal(err)
	}
	got, err := NormalizeCase(f.path, append([]byte{0xef, 0xbb, 0xbf}, raw...), false)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("BOM changed normalized rows")
	}
}

func TestGzipDecodedBodyLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("64 MiB resource bound fixture")
	}
	var compressed bytes.Buffer
	w := gzip.NewWriter(&compressed)
	block := make([]byte, 1<<20)
	for i := 0; i < maxDecodedBody/len(block)+1; i++ {
		if _, err := w.Write(block); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeGzip(compressed.Bytes()); err == nil || err.Error() != "body_decoded_size_limit_exceeded" {
		t.Fatalf("gzip body limit = %v", err)
	}
}

func TestReceiptSymlinkContainment(t *testing.T) {
	f := newNormalizationFixture(t)
	outside := t.TempDir()
	external := filepath.Join(outside, "external.gz")
	if err := os.WriteFile(external, []byte("external"), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(f.root, "objects", "escape.gz")
	if err := os.Symlink(external, link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	_, _, err := verifyBody(Row{"body_gzip": "objects/escape.gz"}, f.root)
	if err == nil || err.Error() != "body_path_outside_source_root" {
		t.Fatalf("symlink escaped root: %v", err)
	}
	// A missing descendant through a linked directory must also resolve the link
	// before reporting absence, since Python rejects its actual outside path.
	if err := os.Symlink(outside, filepath.Join(f.root, "objects", "linked")); err != nil {
		t.Fatal(err)
	}
	_, _, err = verifyBody(Row{"body_gzip": "objects/linked/missing.gz"}, f.root)
	if err == nil || err.Error() != "body_path_outside_source_root" {
		t.Fatalf("linked missing path escaped root: %v", err)
	}
}

func TestMalformedIdentityTypesAreRejectedWithoutPanic(t *testing.T) {
	for _, bad := range []any{[]any{"unexpected"}, Row{"unexpected": "identity"}, 17, true, nil, ""} {
		for _, field := range []string{"case_id", "case_number"} {
			f := newNormalizationFixture(t)
			obj(f.record["listing"])[field] = bad
			raw, err := json.Marshal(f.record)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := NormalizeCase(f.path, raw, false); err == nil || err.Error() != "case_identity_missing" {
				t.Errorf("listing %s %T error = %v", field, bad, err)
			}
			f = newNormalizationFixture(t)
			obj(f.record["detail"])[field] = bad
			raw, err = json.Marshal(f.record)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := NormalizeCase(f.path, raw, false); err == nil || err.Error() != "detail_identity_mismatch" {
				t.Errorf("detail %s %T error = %v", field, bad, err)
			}
		}
	}
	for _, field := range []string{"case_id", "case_number"} {
		f := newNormalizationFixture(t)
		record := obj(f.record["listing"])
		record["identity_verified"] = true
		record[field] = Row{"unexpected": "live identity"}
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := NormalizeCase(f.path, raw, true); err == nil || err.Error() != "case_identity_missing" {
			t.Errorf("live %s error = %v", field, err)
		}
	}
}

// SIPP_NORMALIZE_BENCHMARK points to an existing synthetic case fixture; this
// benchmark only reads its JSON and receipt objects.
func BenchmarkNormalizeArchive(b *testing.B) {
	path := os.Getenv("SIPP_NORMALIZE_BENCHMARK")
	if path == "" {
		b.Skip("set SIPP_NORMALIZE_BENCHMARK to an archive fixture JSON")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := NormalizeCase(path, raw, false); err != nil {
			b.Fatal(err)
		}
	}
}
