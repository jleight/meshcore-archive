package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"
	"unicode"

	"gopkg.in/yaml.v3"
)

// Archive describes the mesh the archive records, for the views and the docs
// that `serve` and `sql` publish. Private channel keys are only published if
// PublishChannelKeys is set; otherwise only their one-byte hashes are.
type Archive struct {
	// Description completes "Every packet that MeshCore observers in ...
	// report", e.g. "the Western New York area". Optional.
	Description string `yaml:"description"`

	// TimeZone is what observer timestamps without a UTC offset are read in.
	// Some clients send local time with no offset. Defaults to UTC.
	TimeZone string `yaml:"timeZone"`

	// RegionTimeZones overrides TimeZone for regions (the topic's second
	// segment) whose observers keep a different local time.
	RegionTimeZones map[string]string `yaml:"regionTimeZones"`

	// DefaultRegions are the regions (topic segments, e.g. BUF) the web
	// dashboard and channels pages show until a viewer picks their own. Empty
	// means all of them. The Query page and DuckDB always see every region.
	DefaultRegions []string `yaml:"defaultRegions"`

	// RegionNames names regions in the web page's region picker. Regions are
	// usually airport codes, which are named from OurAirports; this adds
	// names for other codes (e.g. test) or replaces an airport's city with a
	// better-known one (e.g. YKF: Kitchener-Waterloo).
	RegionNames map[string]string `yaml:"regionNames"`

	// Channels to name in the channels view. Public is always included.
	Channels []Channel `yaml:"channels"`

	// PublishChannelKeys puts private channels' keys in the channels view, so
	// the web page decrypts their messages without the viewer pasting a key.
	// Everyone who can log in can then read them. Public and hashtag keys are
	// always published, since anyone can derive them from the name.
	PublishChannelKeys bool `yaml:"publishChannelKeys"`
}

// Channel is a group channel. A hashtag channel ("#name") needs no key: its
// key is derived from the name. Any other channel needs its key.
type Channel struct {
	Name string `yaml:"name"`
	// Key is the channel secret in hex, 16 or 32 bytes.
	Key string `yaml:"key"`
}

// PublicChannelKey is the well-known key of MeshCore's default Public channel.
const PublicChannelKey = "8b3387e9c5cdea6ac9e5edbaa115cd72"

// DefaultArchive is the configuration used when no file is given.
func DefaultArchive() *Archive {
	a := &Archive{}
	_ = a.validate()
	return a
}

// LoadArchive reads and validates the archive configuration at path.
func LoadArchive(path string) (*Archive, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	a := &Archive{}
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	if err := dec.Decode(a); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := a.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return a, nil
}

func (a *Archive) validate() error {
	var errs []error
	if a.TimeZone == "" {
		a.TimeZone = "UTC"
	}
	if _, err := time.LoadLocation(a.TimeZone); err != nil {
		errs = append(errs, fmt.Errorf("timeZone: %w", err))
	}
	for region, tz := range a.RegionTimeZones {
		if _, err := time.LoadLocation(tz); err != nil {
			errs = append(errs, fmt.Errorf("regionTimeZones.%s: %w", region, err))
		}
	}
	for i, c := range a.Channels {
		if _, err := c.Hash(); err != nil {
			errs = append(errs, fmt.Errorf("channels[%d]: %w", i, err))
		}
	}
	return errors.Join(errs...)
}

// Hash is the channel's one-byte hash as uppercase hex, the first byte of
// sha256(key). A hashtag channel's key is the first 16 bytes of sha256(name).
func (c Channel) Hash() (string, error) {
	key, err := c.Secret()
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(key)
	return strings.ToUpper(hex.EncodeToString(sum[:1])), nil
}

// Secret is the channel's key: the configured one, or for a hashtag channel
// without one, the first 16 bytes of sha256(name).
func (c Channel) Secret() ([]byte, error) {
	if c.Name == "" {
		return nil, errors.New("name is required")
	}
	if strings.ContainsFunc(c.Name, unicode.IsControl) {
		return nil, fmt.Errorf("%q: name has control characters", c.Name)
	}
	if c.Key == "" {
		if !strings.HasPrefix(c.Name, "#") {
			return nil, fmt.Errorf("%q needs a key; only hashtag channels (#name) derive theirs from the name", c.Name)
		}
		sum := sha256.Sum256([]byte(c.Name))
		return sum[:16], nil
	}
	key, err := hex.DecodeString(c.Key)
	if err != nil || (len(key) != 16 && len(key) != 32) {
		return nil, fmt.Errorf("%q: key must be 16 or 32 bytes of hex", c.Name)
	}
	return key, nil
}

// public reports whether anyone can know the channel's key: Public's, or a
// hashtag channel's that matches its name.
func (c Channel) public() bool {
	key, err := c.Secret()
	if err != nil {
		return false
	}
	derived, _ := Channel{Name: c.Name}.Secret()
	return strings.EqualFold(hex.EncodeToString(key), PublicChannelKey) || bytes.Equal(key, derived)
}

// ChannelName is one row of the channels view: a hash and every configured
// channel that has it. Keys parallels Names, in lowercase hex, with "" where a
// private key isn't published.
type ChannelName struct {
	Hash  string
	Names []string
	Keys  []string
}

// ChannelNames lists the known channel hashes with their names and keys,
// sorted by hash. Public is included unless a configured channel uses its key.
func (a *Archive) ChannelNames() []ChannelName {
	channels := a.Channels
	public := true
	for _, c := range channels {
		if strings.EqualFold(c.Key, PublicChannelKey) {
			public = false
		}
	}
	if public {
		channels = append([]Channel{{Name: "Public", Key: PublicChannelKey}}, channels...)
	}

	rows := map[string]*ChannelName{}
	for _, c := range channels {
		h, err := c.Hash()
		if err != nil {
			continue // rejected by validate
		}
		key := ""
		if c.public() || a.PublishChannelKeys {
			secret, _ := c.Secret()
			key = hex.EncodeToString(secret)
		}
		r := rows[h]
		if r == nil {
			r = &ChannelName{Hash: h}
			rows[h] = r
		}
		r.Names = append(r.Names, c.Name)
		r.Keys = append(r.Keys, key)
	}
	out := make([]ChannelName, 0, len(rows))
	for _, r := range rows {
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Hash < out[j].Hash })
	return out
}
