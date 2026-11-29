// Package config loads the recorder's YAML configuration.
package config

import (
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the recorder configuration.
type Config struct {
	// Output is the directory raw segments are written under.
	Output string `yaml:"output"`

	// SegmentInterval is how long each raw segment covers. It must divide an
	// hour evenly, so segments never straddle an hour boundary.
	SegmentInterval time.Duration `yaml:"segmentInterval"`

	// Instance names this recorder in client IDs and segment file names. It
	// defaults to the hostname, which is the pod name in Kubernetes.
	Instance string `yaml:"instance"`

	// HealthAddr is where /healthz is served. Empty disables it.
	HealthAddr string `yaml:"healthAddr"`

	Brokers []Broker `yaml:"brokers"`
}

// Broker is one MQTT broker to record from.
type Broker struct {
	// Name identifies the broker in the archive. Keep it stable: it is stored
	// with every message.
	Name string `yaml:"name"`

	// URL is tcp://, ssl://, ws:// or wss://. WebSocket URLs need the path,
	// usually /mqtt.
	URL string `yaml:"url"`

	Username string   `yaml:"username"`
	Password string   `yaml:"password"`
	Topics   []string `yaml:"topics"`
}

// Load reads and validates the configuration at path.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	c := &Config{
		SegmentInterval: 5 * time.Minute,
		HealthAddr:      ":8080",
	}
	if err := yaml.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}

	if c.Instance == "" {
		if c.Instance, err = os.Hostname(); err != nil {
			return nil, err
		}
	}

	return c, c.validate()
}

func (c *Config) validate() error {
	var errs []error

	if c.Output == "" {
		errs = append(errs, errors.New("output is required"))
	}
	if c.SegmentInterval < time.Minute || time.Hour%c.SegmentInterval != 0 {
		errs = append(errs, fmt.Errorf("segmentInterval %s must be at least 1m and divide 1h evenly", c.SegmentInterval))
	}
	if len(c.Brokers) == 0 {
		errs = append(errs, errors.New("at least one broker is required"))
	}

	seen := map[string]bool{}
	for i := range c.Brokers {
		b := &c.Brokers[i]
		if b.Name == "" || b.URL == "" {
			errs = append(errs, fmt.Errorf("broker %d: name and url are required", i))
		}
		if seen[b.Name] {
			errs = append(errs, fmt.Errorf("broker %q is listed twice", b.Name))
		}
		seen[b.Name] = true
		if len(b.Topics) == 0 {
			b.Topics = []string{"meshcore/#"}
		}
	}

	return errors.Join(errs...)
}
