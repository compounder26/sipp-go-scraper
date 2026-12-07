package main

import (
	"bytes"
	"compress/gzip"
	"strings"
	"testing"
)

const observedPHPNotice = "<div style=\"border:1px solid #990000;padding-left:20px;margin:0 0 10px 0;\">\r\n\r\n<h4>A PHP Error was encountered</h4>\r\n\r\n<p>Severity: Notice</p>\r\n<p>Message:  Undefined variable: where</p>\r\n<p>Filename: controllers/list_perkara.php</p>\r\n<p>Line Number: 227</p>\r\n\r\n</div>"

func phpNoticeTestGzip(t *testing.T, body []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	if _, err := z.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func TestPHPNoticeGzipPreservesObservedPrefix(t *testing.T) {
	if len(observedPHPNotice) != 268 {
		t.Fatal("fixture no longer matches frozen prefix length")
	}
	plain := []byte(`<html><div id="pageTitle">DATA SELURUH PERKARA</div>Total : 1.864 Perkara</html>`)
	want := append([]byte(observedPHPNotice), plain...)
	encoded := append([]byte(observedPHPNotice), phpNoticeTestGzip(t, plain)...)
	got, err := decodeHTTPBody(encoded, 10000)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("prefix preservation: %q, %v", got, err)
	}
	// Nested ordinary gzip and Notices keep provenance in encounter order.
	inner := append([]byte(observedPHPNotice), phpNoticeTestGzip(t, plain)...)
	outer := append([]byte(observedPHPNotice), phpNoticeTestGzip(t, inner)...)
	got, err = decodeHTTPBody(outer, 10000)
	want = append([]byte(observedPHPNotice+observedPHPNotice), plain...)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("nested prefix preservation: %v", err)
	}
}

func TestPHPNoticeGzipRejectsUnobservedPrefixes(t *testing.T) {
	compressed := phpNoticeTestGzip(t, []byte("listing"))
	for name, prefix := range map[string]string{
		"script_before_notice": "<script>challenge()</script>" + observedPHPNotice,
		"verification":         "<h1>Bot Verification</h1>",
		"script_in_message":    strings.Replace(observedPHPNotice, "Undefined variable: where", "<script>challenge()</script>", 1),
		"other_div":            strings.Replace(observedPHPNotice, "border:1px solid #990000", "border:0", 1),
		"incomplete_notice":    strings.TrimSuffix(observedPHPNotice, "</div>"),
		"gap_after_notice":     observedPHPNotice + "ordinary HTML",
		"oversize_notice":      strings.Replace(observedPHPNotice, "Undefined variable: where", strings.Repeat("x", 4096), 1),
	} {
		t.Run(name, func(t *testing.T) {
			body := append([]byte(prefix), compressed...)
			got, err := decodeHTTPBody(body, 20000)
			if err != nil || !bytes.Equal(got, body) {
				t.Fatalf("unobserved prefix changed: %v", err)
			}
		})
	}
}

func TestPHPNoticeGzipChecksLimitsChecksumAndLayers(t *testing.T) {
	plain := bytes.Repeat([]byte("listing"), 1000)
	encoded := append([]byte(observedPHPNotice), phpNoticeTestGzip(t, plain)...)
	got, err := decodeHTTPBody(encoded, int64(len(observedPHPNotice)+len(plain)-1))
	if err == nil || err.Error() != "decoded_response_exceeds_max_bytes" || int64(len(got)) != int64(len(observedPHPNotice)+len(plain)) {
		t.Fatalf("final limit: bytes=%d err=%v", len(got), err)
	}
	// The retained prefix counts toward the initial encoded-layer bound too.
	if _, err = decodeHTTPBody(encoded, int64(len(encoded)-1)); err == nil || err.Error() != "decoded_response_exceeds_max_bytes" {
		t.Fatalf("initial layer limit: %v", err)
	}
	bad := append([]byte(nil), encoded...)
	bad[len(bad)-8] ^= 1
	if _, err = decodeHTTPBody(bad, 10000); err == nil {
		t.Fatal("gzip CRC corruption accepted")
	}
	// Check the bound on a large intermediate layer even if its final content
	// would be small; a Notice is never an excuse to skip nested limits.
	inner := append([]byte(observedPHPNotice), phpNoticeTestGzip(t, []byte("x"))...)
	inner = append(inner, bytes.Repeat([]byte(" "), 2000)...)
	outer := phpNoticeTestGzip(t, inner)
	if _, err = decodeHTTPBody(outer, 1000); err == nil || err.Error() != "decoded_response_exceeds_max_bytes" {
		t.Fatalf("intermediate layer limit: %v", err)
	}
	nested := []byte("listing")
	for i := 0; i < 4; i++ {
		nested = append([]byte(observedPHPNotice), phpNoticeTestGzip(t, nested)...)
	}
	if _, err = decodeHTTPBody(nested, 10000); err == nil || err.Error() != "too_many_gzip_layers" {
		t.Fatalf("nested layer cap: %v", err)
	}
}
