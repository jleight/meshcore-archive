package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestChannelHash(t *testing.T) {
	for _, tc := range []struct {
		c    Channel
		want string
	}{
		{Channel{Name: "Public", Key: PublicChannelKey}, "11"},
		{Channel{Name: "Public", Key: strings.ToUpper(PublicChannelKey)}, "11"},
		{Channel{Name: "#test"}, "D9"},
	} {
		got, err := tc.c.Hash()
		if err != nil || got != tc.want {
			t.Errorf("%+v: got %q, %v; want %q", tc.c, got, err, tc.want)
		}
	}
	for _, c := range []Channel{
		{Name: "private"},            // needs a key
		{Name: "short", Key: "0123"}, // wrong length
		{Name: "nothex", Key: strings.Repeat("zz", 16)},
		{Key: PublicChannelKey},               // no name
		{Name: "a\nb", Key: PublicChannelKey}, // would break the SQL splitter
	} {
		if _, err := c.Hash(); err == nil {
			t.Errorf("%+v: want an error", c)
		}
	}
}

func TestChannelNames(t *testing.T) {
	a := &Archive{Channels: []Channel{{Name: "#test"}}}
	got := a.ChannelNames()
	if len(got) != 2 || got[0] != (ChannelName{"11", "Public"}) || got[1] != (ChannelName{"D9", "#test"}) {
		t.Errorf("got %v", got)
	}

	// Configuring the Public key replaces the built-in name.
	a = &Archive{Channels: []Channel{{Name: "Default", Key: PublicChannelKey}}}
	if got := a.ChannelNames(); len(got) != 1 || got[0].Name != "Default" {
		t.Errorf("got %v", got)
	}

	// Colliding hashes share a row rather than duplicating joins.
	a = &Archive{Channels: []Channel{{Name: "Other", Key: PublicChannelKey}, {Name: "Again", Key: PublicChannelKey}}}
	if got := a.ChannelNames(); len(got) != 1 || got[0].Name != "Other or Again" {
		t.Errorf("got %v", got)
	}
}

func TestLoadArchive(t *testing.T) {
	dir := t.TempDir()
	write := func(body string) string {
		p := filepath.Join(dir, "archive.yaml")
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}

	a, err := LoadArchive(write(""))
	if err != nil || a.TimeZone != "UTC" {
		t.Fatalf("empty file: %+v, %v", a, err)
	}

	a, err = LoadArchive(write(`
timeZone: America/New_York
regionTimeZones:
  YYZ: America/Toronto
channels:
  - name: "#test"
`))
	if err != nil || a.TimeZone != "America/New_York" || a.RegionTimeZones["YYZ"] != "America/Toronto" || len(a.Channels) != 1 {
		t.Fatalf("got %+v, %v", a, err)
	}

	for _, body := range []string{
		"timeZone: Mars/Olympus_Mons\n",
		"regionTimeZones:\n  BUF: Nowhere\n",
		"channels:\n  - name: secret\n",
		"timezone: UTC\n", // misspelt keys are errors, not silently ignored
	} {
		if _, err := LoadArchive(write(body)); err == nil {
			t.Errorf("%q: want an error", body)
		}
	}
}
