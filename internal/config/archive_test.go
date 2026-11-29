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
	if len(got) != 2 || got[0].Hash != "11" || got[0].Names[0] != "Public" || got[1].Hash != "D9" || got[1].Names[0] != "#test" {
		t.Errorf("got %v", got)
	}

	// Configuring the Public key replaces the built-in name.
	a = &Archive{Channels: []Channel{{Name: "Default", Key: PublicChannelKey}}}
	if got := a.ChannelNames(); len(got) != 1 || len(got[0].Names) != 1 || got[0].Names[0] != "Default" {
		t.Errorf("got %v", got)
	}

	// Colliding hashes share a row rather than duplicating joins.
	a = &Archive{Channels: []Channel{{Name: "Other", Key: PublicChannelKey}, {Name: "Again", Key: PublicChannelKey}}}
	if got := a.ChannelNames(); len(got) != 1 || strings.Join(got[0].Names, ",") != "Other,Again" {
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

func TestChannelKeys(t *testing.T) {
	private := strings.Repeat("ab", 16)
	channels := []Channel{
		{Name: "#test"},
		{Name: "#test", Key: private}, // a hashtag name with someone's own key is private
		{Name: "Club", Key: private},
	}
	keys := func(a *Archive) map[string]string {
		m := map[string]string{}
		for _, r := range a.ChannelNames() {
			for i, n := range r.Names {
				m[r.Hash+" "+n] = r.Keys[i]
			}
		}
		return m
	}

	hidden := keys(&Archive{Channels: channels})
	if hidden["11 Public"] != PublicChannelKey || hidden["D9 #test"] != "9cd8fcf22a47333b591d96a2b848b73f" {
		t.Errorf("derivable keys missing: %v", hidden)
	}
	for k, v := range hidden {
		if v == private {
			t.Errorf("%s: private key published without publishChannelKeys", k)
		}
	}

	shown := keys(&Archive{Channels: channels, PublishChannelKeys: true})
	n := 0
	for _, v := range shown {
		if v == private {
			n++
		}
	}
	if n != 2 {
		t.Errorf("want both private keys published, got %v", shown)
	}
}
