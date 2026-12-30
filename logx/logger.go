// Package logx defines a small logging interface used across agcron so that
// callers can plug in their own logger (zap, slog, logrus, ...) instead of the
// standard library logger. A default implementation backed by log/slog is
// provided via Default.
package logx

import (
	"fmt"
	"log/slog"
	"os"
)

// Logger is the minimal logging surface agcron needs. Implementations must be
// safe for concurrent use from multiple goroutines.
type Logger interface {
	// Debugf logs a formatted message at debug level.
	Debugf(format string, args ...any)
	// Infof logs a formatted message at info level.
	Infof(format string, args ...any)
	// Warnf logs a formatted message at warning level.
	Warnf(format string, args ...any)
	// Errorf logs a formatted message at error level.
	Errorf(format string, args ...any)
}

// slogLogger adapts a *slog.Logger to the Logger interface.
type slogLogger struct {
	l *slog.Logger
}

// Default returns a Logger backed by log/slog that writes text-format records
// to stderr. Debug level is enabled so that Debugf messages are emitted.
func Default() Logger {
	return FromSlog(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})))
}

// FromSlog wraps a *slog.Logger as a Logger, allowing callers to reuse their
// existing slog configuration (handler, level, attributes). A nil logger falls
// back to Default.
func FromSlog(l *slog.Logger) Logger {
	if l == nil {
		return Default()
	}
	return &slogLogger{l: l}
}

func (s *slogLogger) Debugf(format string, args ...any) {
	s.l.Debug(fmt.Sprintf(format, args...))
}

func (s *slogLogger) Infof(format string, args ...any) {
	s.l.Info(fmt.Sprintf(format, args...))
}

func (s *slogLogger) Warnf(format string, args ...any) {
	s.l.Warn(fmt.Sprintf(format, args...))
}

func (s *slogLogger) Errorf(format string, args ...any) {
	s.l.Error(fmt.Sprintf(format, args...))
}

// Noop returns a Logger that discards everything. Useful for tests or silent runs.
func Noop() Logger {
	return noopLogger{}
}

type noopLogger struct{}

func (noopLogger) Debugf(format string, args ...any) {}
func (noopLogger) Infof(format string, args ...any)  {}
func (noopLogger) Warnf(format string, args ...any)  {}
func (noopLogger) Errorf(format string, args ...any) {}

// With returns lg when non-nil, otherwise the Default logger. It is a
// convenience so constructors can accept a nullable Logger and always end up
// with a usable one.
func With(lg Logger) Logger {
	if lg == nil {
		return Default()
	}
	return lg
}
