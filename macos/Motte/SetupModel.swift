import Foundation
import Observation
import os

protocol ExtensionStatusSource: Sendable {
    func isEnabled(bundleID: String) async throws -> Bool?
}

@MainActor
protocol GuidePresenting: AnyObject {
    func show(onClose: @escaping @MainActor () -> Void)
    func close()
    func followSettingsWindow()
}

enum ExtensionStatus: Equatable {
    case checking
    case off
    case on
    case notFound
    case failed
}

@MainActor
@Observable
final class SetupModel {
    private(set) var status = ExtensionStatus.checking
    private(set) var isGuideOpen = false
    let hasGroupContainer: Bool

    private let source: any ExtensionStatusSource
    private let guide: any GuidePresenting
    private let bundleID: String
    private let openSettings: @MainActor () -> Bool
    private let clock: any Clock<Duration>
    private let logger = Logger(subsystem: "com.majorcontext.motte", category: "setup")
    private var guideTask: Task<Void, Never>?

    private static let guideLifetime = 120

    init(
        source: any ExtensionStatusSource,
        guide: any GuidePresenting,
        bundleID: String,
        openSettings: @escaping @MainActor () -> Bool,
        hasGroupContainer: Bool,
        clock: any Clock<Duration> = ContinuousClock()
    ) {
        self.source = source
        self.guide = guide
        self.bundleID = bundleID
        self.openSettings = openSettings
        self.hasGroupContainer = hasGroupContainer
        self.clock = clock
    }

    func refresh() async {
        do {
            switch try await source.isEnabled(bundleID: bundleID) {
            case true: status = .on
            case false: status = .off
            case nil: status = .notFound
            }
        } catch {
            logger.error("status check failed: \(error.localizedDescription, privacy: .public)")
            status = .failed
        }
        if status == .on { closeGuide() }
    }

    func openSystemSettings() {
        guard openSettings() else {
            logger.error("System Settings did not open")
            return
        }
        guard status != .on else { return }
        isGuideOpen = true
        guide.show { [weak self] in self?.guideDidClose() }
        watchGuide()
    }

    func closeGuide() {
        guard isGuideOpen else { return }
        guideDidClose()
        guide.close()
    }

    private func guideDidClose() {
        isGuideOpen = false
        guideTask?.cancel()
        guideTask = nil
    }

    private func watchGuide() {
        guideTask?.cancel()
        guideTask = Task { [weak self, clock] in
            for _ in 0..<Self.guideLifetime {
                try? await clock.sleep(for: .seconds(1))
                guard !Task.isCancelled, let self else { return }
                guide.followSettingsWindow()
                await refresh()
                if status == .on { return }
            }
            self?.closeGuide()
        }
    }
}
