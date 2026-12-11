#!/bin/bash
# Runs the lower kernel tests as root under a watchdog that lives outside the test process: a Go process that is stuck
# in a stop-the-world cannot abort its own FUSE connections. At the limit it prints the state of the connections and the
# kernel stack of every thread, asks for the Go stacks, then aborts every connection and kills the process. It aborts
# every connection of the machine, so run it only on a disposable runner.
set -eu
regex=$1
limit=${2:-90}
dir=$(mktemp -d)
trap 'sudo rm -rf "$dir"' EXIT
bin=$dir/lower.test
go test -c -race -o "$bin" ./internal/vfs/lower
cd internal/vfs/lower
set +e
sudo -E env GORACE=atexit_sleep_ms=0 MOTTE_TEST_REQUIRE_FUSE=1 "$bin" -test.v -test.count=1 -test.timeout "$((limit + 120))s" -test.run "$regex" &
pid=$!
for _ in $(seq "$limit"); do
  kill -0 "$pid" 2>/dev/null || break
  sleep 1
done
if kill -0 "$pid" 2>/dev/null; then
  echo "::group::watchdog: the test is still running after ${limit}s"
  grep fuse /proc/self/mountinfo || true
  for c in /sys/fs/fuse/connections/*; do echo "$c waiting=$(sudo cat "$c/waiting")"; done
  real=$(pgrep -f "^$bin" | tail -1)
  for t in /proc/"$real"/task/*; do
    echo "thread $(basename "$t") $(sudo cat "$t/comm") state=$(sudo awk '/^State/{print $2}' "$t/status") wchan=$(sudo cat "$t/wchan")"
    sudo cat "$t/stack" 2>/dev/null | head -12
  done
  echo "::endgroup::"
  sudo kill -QUIT "$real"
  sleep 5
  for c in /sys/fs/fuse/connections/*; do echo 1 | sudo tee "$c/abort" >/dev/null; done
  sleep 5
  sudo kill -KILL "$real" 2>/dev/null
  wait "$pid"
  exit 1
fi
wait "$pid"
