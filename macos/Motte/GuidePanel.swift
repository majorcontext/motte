import AppKit
import SwiftUI

@MainActor
final class GuidePanelController: NSObject, GuidePresenting, NSWindowDelegate {
    private var panel: NSPanel?
    private var onClose: (@MainActor () -> Void)?
    private var isBesideSettings = false

    private static let size = NSSize(width: 320, height: ExtensionSettings.needsInfoButtonHint ? 150 : 112)
    private static let gap: CGFloat = 12

    func show(onClose: @escaping @MainActor () -> Void) {
        self.onClose = onClose
        let panel = panel ?? makePanel()
        self.panel = panel
        isBesideSettings = false
        place(panel)
        panel.orderFrontRegardless()
    }

    func close() {
        let closing = panel
        panel = nil
        onClose = nil
        closing?.close()
    }

    func followSettingsWindow() {
        guard let panel, !isBesideSettings else { return }
        place(panel)
    }

    func windowWillClose(_ notification: Notification) {
        let callback = onClose
        panel = nil
        onClose = nil
        callback?()
    }

    private func makePanel() -> NSPanel {
        let panel = FloatingPanel(
            contentRect: NSRect(origin: .zero, size: Self.size),
            styleMask: [.nonactivatingPanel, .titled, .closable, .fullSizeContentView],
            backing: .buffered,
            defer: false
        )
        panel.level = .floating
        panel.hidesOnDeactivate = false
        panel.isReleasedWhenClosed = false
        panel.titleVisibility = .hidden
        panel.titlebarAppearsTransparent = true
        panel.isMovableByWindowBackground = true
        panel.collectionBehavior = [.canJoinAllSpaces, .fullScreenAuxiliary]
        panel.standardWindowButton(.miniaturizeButton)?.isHidden = true
        panel.standardWindowButton(.zoomButton)?.isHidden = true
        panel.delegate = self
        panel.contentView = NSHostingView(rootView: GuideView(showsInfoHint: ExtensionSettings.needsInfoButtonHint))
        return panel
    }

    private func place(_ panel: NSPanel) {
        if let settings = Self.settingsWindowFrame(), let origin = Self.origin(besides: settings) {
            panel.setFrameOrigin(origin)
            isBesideSettings = true
        } else {
            panel.setFrameOrigin(Self.fallbackOrigin())
        }
    }

    private static func settingsWindowFrame() -> NSRect? {
        let options: CGWindowListOption = [.optionOnScreenOnly, .excludeDesktopElements]
        guard let windows = CGWindowListCopyWindowInfo(options, kCGNullWindowID) as? [[String: Any]],
              let primary = NSScreen.screens.first
        else { return nil }
        for window in windows {
            guard window[kCGWindowOwnerName as String] as? String == "System Settings",
                  window[kCGWindowLayer as String] as? Int == 0,
                  let boundsValue = window[kCGWindowBounds as String] as? NSDictionary,
                  let bounds = CGRect(dictionaryRepresentation: boundsValue as CFDictionary)
            else { continue }
            let y = primary.frame.height - bounds.maxY
            return NSRect(x: bounds.minX, y: y, width: bounds.width, height: bounds.height)
        }
        return nil
    }

    private static func origin(besides settings: NSRect) -> NSPoint? {
        guard let screen = NSScreen.screens.first(where: { $0.frame.intersects(settings) }) else { return nil }
        let visible = screen.visibleFrame
        let candidates = [
            NSPoint(x: settings.midX - size.width / 2, y: settings.minY - size.height - gap),
            NSPoint(x: settings.maxX + gap, y: settings.maxY - size.height),
            NSPoint(x: settings.minX - size.width - gap, y: settings.maxY - size.height),
        ]
        return candidates.first { visible.contains(NSRect(origin: $0, size: size)) }
    }

    private static func fallbackOrigin() -> NSPoint {
        let visible = (NSScreen.main ?? NSScreen.screens.first)?.visibleFrame ?? .zero
        return NSPoint(x: visible.midX - size.width / 2, y: visible.minY + 48)
    }
}

private final class FloatingPanel: NSPanel {
    override var canBecomeKey: Bool { false }
    override var canBecomeMain: Bool { false }
}

struct GuideView: View {
    let showsInfoHint: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 10) {
            Text("Switch on MotteFS")
                .font(.headline)
            if showsInfoHint {
                Label("Click ⓘ next to File System Extensions first", systemImage: "info.circle")
                    .font(.callout)
                    .foregroundStyle(.secondary)
            }
            HStack(spacing: 10) {
                Image(nsImage: NSApp.applicationIconImage)
                    .resizable()
                    .frame(width: 32, height: 32)
                Text("MotteFS")
                Spacer()
                Toggle("MotteFS", isOn: .constant(true))
                    .labelsHidden()
                    .toggleStyle(.switch)
                    .allowsHitTesting(false)
            }
            .padding(.horizontal, 12)
            .padding(.vertical, 8)
            .background(.quaternary.opacity(0.6), in: RoundedRectangle(cornerRadius: 10))
            .accessibilityHidden(true)
        }
        .padding(.horizontal, 16)
        .padding(.top, 28)
        .padding(.bottom, 16)
        .frame(width: 320, alignment: .leading)
    }
}
