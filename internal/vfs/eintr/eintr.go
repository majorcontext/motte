// Package eintr repeats a system call that a signal interrupted. The Go runtime sends preemption signals to a
// running thread, and a raw system call that is not restartable then returns EINTR although nothing is wrong.
package eintr

import (
	"errors"

	"golang.org/x/sys/unix"
)

// Do calls f until it returns an error other than EINTR.
func Do(f func() error) error {
	for {
		if err := f(); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

// Value is Do for a call that returns a value.
func Value[T any](f func() (T, error)) (T, error) {
	for {
		v, err := f()
		if !errors.Is(err, unix.EINTR) {
			return v, err
		}
	}
}
