package main

import (
	"os"
	"testing"

	"github.com/oschwald/geoip2-golang"
)

// Set GEOIP_TEST_DB to a DB-IP Country Lite or GeoLite2-Country .mmdb file to
// run this test; it is skipped otherwise.
func TestResolveCountry(t *testing.T) {
	path := os.Getenv("GEOIP_TEST_DB")
	if path == "" {
		t.Skip("GEOIP_TEST_DB not set")
	}
	reader, err := geoip2.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer reader.Close()
	previous := geoipDB
	geoipDB = reader
	defer func() { geoipDB = previous }()

	cases := []struct{ ip, code string }{
		{"8.8.8.8", "US"},
		{"81.2.69.142", "GB"},
		{"10.1.2.3", "LC"},
		{"100.64.10.1", "LC"},
		{"127.0.0.1", "LC"},
		{"not-an-ip", "XX"},
	}
	for _, c := range cases {
		code, name := resolveCountry(c.ip)
		if code != c.code {
			t.Errorf("resolveCountry(%q) = %q (%s), want %q", c.ip, code, name, c.code)
		}
	}
}

func TestRankAnalyticsCountries(t *testing.T) {
	got := rankAnalyticsCountries(map[string]*analyticsCountry{
		"JM": {Code: "JM", Name: "Jamaica", Count: 3},
		"US": {Code: "US", Name: "United States", Count: 1},
		"":   {Count: 0},
	})
	if len(got) != 3 || got[0].Code != "JM" || got[0].Pct != 75 || got[1].Code != "US" {
		t.Fatalf("unexpected ranking: %+v", got)
	}
	if got[2].Code != "XX" || got[2].Name != "Unknown" {
		t.Fatalf("blank country not labelled Unknown: %+v", got[2])
	}
}
