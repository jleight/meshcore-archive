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
// that `serve` and `sql` publish. Nothing in it is secret once loaded: channel
// keys are reduced to their one-byte hashes, and only those are published.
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

	// Channels to name in the channels view. Public is always included.
	Channels []Channel `yaml:"channels"`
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
	if c.Name == "" {
		return "", errors.New("name is required")
	}
	if strings.ContainsFunc(c.Name, unicode.IsControl) {
		return "", fmt.Errorf("%q: name has control characters", c.Name)
	}
	var key []byte
	if c.Key == "" {
		if !strings.HasPrefix(c.Name, "#") {
			return "", fmt.Errorf("%q needs a key; only hashtag channels (#name) derive theirs from the name", c.Name)
		}
		sum := sha256.Sum256([]byte(c.Name))
		key = sum[:16]
	} else {
		var err error
		if key, err = hex.DecodeString(c.Key); err != nil || (len(key) != 16 && len(key) != 32) {
			return "", fmt.Errorf("%q: key must be 16 or 32 bytes of hex", c.Name)
		}
	}
	sum := sha256.Sum256(key)
	return strings.ToUpper(hex.EncodeToString(sum[:1])), nil
}

// ChannelName is one row of the channels view.
type ChannelName struct {
	Hash string
	Name string
}

// ChannelNames maps each known channel hash to its name, sorted by hash.
// Public comes first unless a configured channel uses its key. Channels whose
// hashes collide share a row, their names joined with " or ".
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

	names := map[string][]string{}
	for _, c := range channels {
		h, err := c.Hash()
		if err != nil {
			continue // rejected by validate
		}
		names[h] = append(names[h], c.Name)
	}
	out := make([]ChannelName, 0, len(names))
	for h, n := range names {
		out = append(out, ChannelName{Hash: h, Name: strings.Join(n, " or ")})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Hash < out[j].Hash })
	return out
}
