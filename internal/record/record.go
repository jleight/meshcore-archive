// Package record subscribes to MQTT brokers and writes every message to raw
// segments, untouched apart from the envelope.
package record

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/jleight/meshcore-archive/internal/config"
)

var logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))

// queueSize bounds how many messages wait for the writer. At the ~10 msg/s
// the brokers carry, this is minutes of slack for a slow SMB write.
const queueSize = 65536

type received struct {
	at  time.Time
	msg Message
}

// Run records until ctx is cancelled, then disconnects, flushes the current
// segment, and returns.
func Run(ctx context.Context, cfg *config.Config) error {
	queue := make(chan received, queueSize)

	var dropped atomic.Uint64
	brokers := make([]*broker, len(cfg.Brokers))
	for i, b := range cfg.Brokers {
		brokers[i] = newBroker(b, cfg.Instance, queue, &dropped)
	}

	if cfg.HealthAddr != "" {
		srv := &http.Server{Addr: cfg.HealthAddr, Handler: healthHandler(), ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("health server", "err", err)
			}
		}()
		defer srv.Close()
	}

	w := &segmentWriter{root: cfg.Output, instance: cfg.Instance, interval: cfg.SegmentInterval}
	done := make(chan error, 1)
	go func() { done <- writeLoop(queue, w, brokers, &dropped) }()

	// Connect after the writer is running. Paho retries a failed first
	// connect on its own, so a broker that is down at startup doesn't block
	// recording from the others.
	for _, b := range brokers {
		b.client.Connect()
	}

	var writeErr error
	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case writeErr = <-done:
		logger.Error("writer stopped", "err", writeErr)
	}

	var wg sync.WaitGroup
	for _, b := range brokers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.client.Disconnect(1000)
		}()
	}
	wg.Wait()

	if writeErr != nil {
		return writeErr
	}

	// Every client is disconnected, so nothing else will be queued.
	close(queue)
	return <-done
}

func writeLoop(queue <-chan received, w *segmentWriter, brokers []*broker, dropped *atomic.Uint64) error {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	stats := time.NewTicker(5 * time.Minute)
	defer stats.Stop()

	var errs []error
	for {
		select {
		case r, ok := <-queue:
			if !ok {
				return errors.Join(append(errs, w.close())...)
			}
			if err := w.write(&r.msg, r.at); err != nil {
				// A failed write usually means the share is gone. Exit and
				// let Kubernetes restart the pod; the other replica keeps
				// recording meanwhile.
				return err
			}
		case now := <-tick.C:
			if err := w.rotateIfDue(now); err != nil {
				return err
			}
		case <-stats.C:
			attrs := []any{"dropped", dropped.Load()}
			for _, b := range brokers {
				attrs = append(attrs, b.cfg.Name, b.received.Swap(0))
			}
			logger.Info("received in the last 5m", attrs...)
		}
	}
}

type broker struct {
	cfg      config.Broker
	client   mqtt.Client
	received atomic.Uint64
}

func newBroker(cfg config.Broker, instance string, queue chan<- received, dropped *atomic.Uint64) *broker {
	b := &broker{cfg: cfg}

	opts := mqtt.NewClientOptions().
		AddBroker(cfg.URL).
		SetClientID(clientID(instance, cfg.Name)).
		SetUsername(cfg.Username).
		SetPassword(cfg.Password).
		// Clean sessions: pod names change on every restart, so a persistent
		// session would be orphaned each time and the broker would keep
		// queueing for it. Gaps are covered by the other replica instead.
		SetCleanSession(true).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(5 * time.Second).
		SetMaxReconnectInterval(time.Minute).
		SetKeepAlive(30 * time.Second).
		SetTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}).
		SetOnConnectHandler(b.onConnect).
		SetConnectionLostHandler(func(_ mqtt.Client, err error) {
			logger.Warn("connection lost", "broker", cfg.Name, "err", err)
		}).
		SetReconnectingHandler(func(mqtt.Client, *mqtt.ClientOptions) {
			logger.Info("reconnecting", "broker", cfg.Name)
		}).
		SetDefaultPublishHandler(func(_ mqtt.Client, m mqtt.Message) {
			now := time.Now()
			r := received{at: now, msg: Message{
				ReceivedAt: now.UTC().Format("2006-01-02T15:04:05.000000Z07:00"),
				Broker:     cfg.Name,
				Topic:      m.Topic(),
				Retained:   m.Retained(),
				QoS:        m.Qos(),
			}}
			if p := m.Payload(); utf8.Valid(p) {
				s := string(p)
				r.msg.Payload = &s
			} else {
				r.msg.PayloadB64 = append([]byte(nil), p...)
			}

			select {
			case queue <- r:
				b.received.Add(1)
			default:
				dropped.Add(1)
			}
		})

	b.client = mqtt.NewClient(opts)
	return b
}

// onConnect subscribes on every connect, since a clean session forgets its
// subscriptions when it reconnects.
func (b *broker) onConnect(c mqtt.Client) {
	filters := make(map[string]byte, len(b.cfg.Topics))
	for _, t := range b.cfg.Topics {
		// QoS 1 costs nothing: delivery is downgraded to the publisher's QoS
		// 0 anyway, but a broker that queues or upgrades will honour it.
		filters[t] = 1
	}

	logger.Info("connected", "broker", b.cfg.Name, "topics", b.cfg.Topics)
	tok := c.SubscribeMultiple(filters, nil)
	go func() {
		if tok.WaitTimeout(30*time.Second) && tok.Error() == nil {
			return
		}
		logger.Error("subscribe failed, reconnecting", "broker", b.cfg.Name, "err", tok.Error())
		// Drop the connection so auto-reconnect retries the subscribe.
		c.Disconnect(0)
		c.Connect()
	}()
}

func clientID(instance, broker string) string {
	id := "meshcore-archive-" + instance + "-" + broker
	// MQTT 3.1.1 only guarantees 23 characters, but every broker in use
	// accepts longer IDs. Keep them readable and bounded anyway.
	if len(id) > 128 {
		id = id[:128]
	}
	return strings.ToLower(id)
}

func healthHandler() http.Handler {
	mux := http.NewServeMux()
	// Liveness only: a remote broker being down is not a reason to restart.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
