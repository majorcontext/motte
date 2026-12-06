import Testing

@Suite struct ManualClockTests {
    @Test func aSleepCancelledBeforeItRegistersThrowsAndLeavesNoSleeper() async {
        let clock = ManualClock()
        let sleeping = Task { () -> Bool in
            withUnsafeCurrentTask { $0?.cancel() }
            do {
                try await clock.sleep(until: clock.now.advanced(by: .seconds(10)), tolerance: nil)
                return false
            } catch is CancellationError {
                return true
            } catch {
                return false
            }
        }
        for _ in 0..<1000 where clock.sleeperCount == 0 { await Task.yield() }
        clock.advance(by: .seconds(100))
        #expect(await sleeping.value, "the cancelled sleep did not throw CancellationError")
        #expect(clock.sleeperCount == 0)
    }
}
