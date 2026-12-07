package main

import (
	"bytes"
	"compress/gzip"
	"strings"
	"testing"
)

func gzipFixture(t *testing.T, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	z := gzip.NewWriter(&out)
	if _, err := z.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestNestedGzipDecodingIsBounded(t *testing.T) {
	want := []byte("<form>public registration search</form>")
	encoded := want
	for layer := 0; layer <= 3; layer++ {
		got, err := decodeHTTPBody(encoded, 1000)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("layer %d: %v", layer, err)
		}
		encoded = gzipFixture(t, encoded)
	}
	if _, err := decodeHTTPBody(encoded, 1000); err == nil || err.Error() != "too_many_gzip_layers" {
		t.Fatal("unbounded compression layers accepted")
	}
	encoded = gzipFixture(t, gzipFixture(t, []byte(strings.Repeat("x", 1001))))
	if _, err := decodeHTTPBody(encoded, 1000); err == nil || err.Error() != "decoded_response_exceeds_max_bytes" {
		t.Fatal("nested decompression bypassed decoded byte limit")
	}
	if _, err := decodeHTTPBody([]byte{0x1f, 0x8b, 0}, 1000); err == nil {
		t.Fatal("corrupt gzip accepted")
	}
}

func TestGzipWithObservedLeadingLineBreaks(t *testing.T) {
	want := []byte("<form>registration date</form>")
	for _, prefix := range []string{"\r\n", "\r\r\n"} {
		encoded := append([]byte(prefix), gzipFixture(t, want)...)
		got, err := decodeHTTPBody(encoded, 1000)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("prefixed gzip not decoded: %v", err)
		}
	}
	plain := []byte("\r\n<form>plain HTML</form>")
	got, err := decodeHTTPBody(plain, 1000)
	if err != nil || !bytes.Equal(got, plain) {
		t.Fatal("uncompressed body was altered")
	}
}
