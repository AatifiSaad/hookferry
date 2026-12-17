// Package config reads settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Loader collects every problem, so a bad deployment reports all of its
// mistakes at once instead of one per restart.
type Loader struct {
	errs []error
}

func (l *Loader) String(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func (l *Loader) Required(key string) string {
	v := os.Getenv(key)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s is required", key))
	}
	return v
}

func (l *Loader) Int(key string, def int) int {
	return parse(l, key, def, strconv.Atoi)
}

func (l *Loader) Bool(key string, def bool) bool {
	return parse(l, key, def, strconv.ParseBool)
}

func (l *Loader) Duration(key string, def time.Duration) time.Duration {
	return parse(l, key, def, time.ParseDuration)
}

// Err returns every problem found so far, or nil.
func (l *Loader) Err() error {
	return errors.Join(l.errs...)
}

func parse[T any](l *Loader, key string, def T, f func(string) (T, error)) T {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	v, err := f(raw)
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: invalid value %q", key, raw))
		return def
	}
	return v
}
