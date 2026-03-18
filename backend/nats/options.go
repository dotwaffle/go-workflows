package nats

import (
	"time"

	"github.com/cschleiden/go-workflows/backend"
)

// Options configures the NATS JetStream backend.
type Options struct {
	*backend.Options

	// BlockTimeout is the timeout for blocking poll operations when dequeuing workflow or activity tasks.
	BlockTimeout time.Duration

	// StreamPrefix is the prefix for all NATS stream subjects and KV bucket names.
	StreamPrefix string

	// TimerPollInterval controls how frequently the background goroutine checks for due timers.
	TimerPollInterval time.Duration

	// AutoExpiration sets the duration after which finished runs will be removed from the data store.
	// If set to 0 (default), runs will never expire and need to be manually removed.
	AutoExpiration time.Duration

	// AutoExpirationContinueAsNew sets the duration after which runs completed with ContinueAsNew
	// automatically expire. If set to 0 (default), the overall AutoExpiration setting is used.
	AutoExpirationContinueAsNew time.Duration
}

// Option configures the NATS backend.
type Option func(*Options)

// WithStreamPrefix sets the prefix for all NATS stream subjects and KV bucket names.
func WithStreamPrefix(prefix string) Option {
	return func(o *Options) {
		o.StreamPrefix = prefix
	}
}

// WithBlockTimeout sets the timeout for blocking poll operations when dequeuing tasks.
func WithBlockTimeout(timeout time.Duration) Option {
	return func(o *Options) {
		o.BlockTimeout = timeout
	}
}

// WithAutoExpiration sets the duration after which finished runs will expire from the data store.
// If set to 0 (default), runs will never expire and need to be manually removed.
func WithAutoExpiration(expireFinishedRunsAfter time.Duration) Option {
	return func(o *Options) {
		o.AutoExpiration = expireFinishedRunsAfter
	}
}

// WithAutoExpirationContinueAsNew sets the duration after which runs completed with ContinueAsNew
// automatically expire. If set to 0 (default), the overall AutoExpiration setting is used.
func WithAutoExpirationContinueAsNew(expireContinuedAsNewRunsAfter time.Duration) Option {
	return func(o *Options) {
		o.AutoExpirationContinueAsNew = expireContinuedAsNewRunsAfter
	}
}

// WithTimerPollInterval sets how frequently the background goroutine checks for due timers.
func WithTimerPollInterval(interval time.Duration) Option {
	return func(o *Options) {
		o.TimerPollInterval = interval
	}
}

// WithBackendOptions applies generic backend options.
func WithBackendOptions(opts ...backend.BackendOption) Option {
	return func(o *Options) {
		for _, opt := range opts {
			opt(o.Options)
		}
	}
}
