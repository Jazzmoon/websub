package websub

import "log/slog"

// This package logs through [log/slog] rather than an interface of its own.
// Nothing is emitted unless [WithLogger] is given a logger, so importing
// this package never adds output to a program that did not ask for it.
func defaultLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}
