package streams

import "time"

// config holds the resolved App configuration.
type config struct {
	appID        string
	group        string // explicit consumer group override ("" = derive from appID)
	pollInterval time.Duration
	acks         int
	timeout      time.Duration
	onError      ErrorHandler
}

func defaultConfig() config {
	return config{
		appID:        "gofka-streams",
		pollInterval: 100 * time.Millisecond,
		acks:         1,
		timeout:      10 * time.Second,
		onError:      func(Record, error) Decision { return Stop },
	}
}

// Option customizes a Builder/App.
type Option func(*config)

// WithAppID sets the application ID. The default consumer group is
// "streams-<appID>", and changelog restore groups are derived from it.
func WithAppID(id string) Option {
	return func(c *config) {
		if id != "" {
			c.appID = id
		}
	}
}

// WithConsumerGroup overrides the consumer group used for source topics
// (instead of the default "streams-<appID>").
func WithConsumerGroup(group string) Option {
	return func(c *config) { c.group = group }
}

// WithPollInterval sets how long a source task sleeps when its topic has no
// new records (and the client consumer's poll timeout).
func WithPollInterval(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.pollInterval = d
		}
	}
}

// WithAcks sets the producer acks level (0, 1 or -1) for sink and changelog
// writes. Use -1 (all ISR) for the strongest durability before offsets are
// committed.
func WithAcks(acks int) Option {
	return func(c *config) { c.acks = acks }
}

// WithErrorHandler installs the handler consulted when processing a record
// fails. The default handler returns Stop.
func WithErrorHandler(h ErrorHandler) Option {
	return func(c *config) {
		if h != nil {
			c.onError = h
		}
	}
}
