// Package worldstop limits how long the Go runtime can take to stop the world.
package worldstop

import "time"

// Limit starts a goroutine that keeps a timer due every 100 ms for the life of the process. In Go 1.26 and 1.27 a stop
// can miss a goroutine that enters a system call, and then waits until the monitor thread of the runtime takes the
// processor of that goroutine. The monitor thread sleeps until the next timer, or for 60 s without one
// (go.dev/issue/81759), so the timer limits that sleep. It is no hard limit of the stop: the monitor thread can need
// more than one look, and the timer does not count before the first wait and between a tick and the next wait. The
// goroutine does nothing but wait, to keep those moments short.
//
// Remove this package when go.mod requires Go 1.27.6, which has the fix.
func Limit() {
	go func() {
		for range time.Tick(100 * time.Millisecond) {
		}
	}()
}
