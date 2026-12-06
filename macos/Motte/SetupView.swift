import AppKit
import SwiftUI

struct SetupView: View {
    let model: SetupModel
    @Environment(\.accessibilityReduceMotion) private var reduceMotion

    private var isOn: Bool { model.status == .on }

    var body: some View {
        VStack(spacing: 0) {
            header
            Group {
                if isOn {
                    success
                        .transition(.opacity.combined(with: .scale(scale: 0.97)))
                } else {
                    setup
                        .transition(.opacity)
                }
            }
            .frame(maxHeight: .infinity)
        }
        .padding(.horizontal, 40)
        .padding(.vertical, 32)
        .frame(width: 520, height: 460)
        .animation(reduceMotion ? nil : .easeOut(duration: 0.25), value: isOn)
        .task {
            await model.refresh()
            for await _ in NotificationCenter.default.notifications(named: NSApplication.didBecomeActiveNotification) {
                await model.refresh()
            }
        }
    }

    private var header: some View {
        VStack(spacing: 8) {
            Image(nsImage: NSApp.applicationIconImage)
                .resizable()
                .frame(width: 80, height: 80)
                .accessibilityHidden(true)
            Text("Turn on MotteFS")
                .font(.largeTitle.bold())
            Text("MotteFS mounts a workspace as a folder on your Mac.")
                .foregroundStyle(.secondary)
                .multilineTextAlignment(.center)
        }
        .padding(.bottom, 24)
    }

    private var setup: some View {
        VStack(spacing: 20) {
            VStack(alignment: .leading, spacing: 12) {
                StepRow(number: 1, text: "Open System Settings.")
                StepRow(number: 2, text: "Switch on MotteFS.")
                StepRow(number: 3, text: "Come back here.")
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .padding(16)
            .background(.quaternary.opacity(0.5), in: RoundedRectangle(cornerRadius: 12))

            Button("Open System Settings") { model.openSystemSettings() }
                .buttonStyle(.borderedProminent)
                .controlSize(.large)
                .keyboardShortcut(.defaultAction)

            StatusRow(status: model.status)
            if !model.hasGroupContainer {
                Text("Motte couldn't create its shared folder, so mounts will fail.")
                    .font(.footnote)
                    .foregroundStyle(.secondary)
            }
            Spacer(minLength: 0)
        }
    }

    private var success: some View {
        VStack(spacing: 10) {
            Spacer(minLength: 0)
            Image(systemName: "checkmark.circle.fill")
                .font(.system(size: 56))
                .foregroundStyle(.green)
                .accessibilityHidden(true)
            Text("MotteFS is on")
                .font(.title2.weight(.semibold))
            Text("You can close this window.")
                .foregroundStyle(.secondary)
            Spacer(minLength: 0)
        }
    }
}

private struct StepRow: View {
    let number: Int
    let text: LocalizedStringKey

    var body: some View {
        HStack(spacing: 12) {
            Text("\(number)")
                .font(.callout.weight(.semibold))
                .monospacedDigit()
                .foregroundStyle(.white)
                .frame(width: 24, height: 24)
                .background(Color.accentColor, in: Circle())
                .accessibilityHidden(true)
            Text(text)
        }
        .accessibilityElement(children: .combine)
    }
}

private struct StatusRow: View {
    let status: ExtensionStatus

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 8) {
            switch status {
            case .checking:
                ProgressView().controlSize(.small)
                Text("Checking MotteFS…")
            case .off:
                Image(systemName: "circle").foregroundStyle(.secondary)
                Text("MotteFS is off")
            case .on:
                Image(systemName: "checkmark.circle.fill").foregroundStyle(.green)
                Text("MotteFS is on")
            case .notFound:
                Image(systemName: "exclamationmark.triangle.fill").foregroundStyle(.orange)
                Text("MotteFS isn't registered. Move Motte to /Applications and open it again.")
            case .failed:
                Image(systemName: "exclamationmark.triangle.fill").foregroundStyle(.orange)
                Text("Couldn't check MotteFS. Open this window again in a moment.")
            }
        }
        .font(.callout)
        .foregroundStyle(.secondary)
        .multilineTextAlignment(.leading)
        .accessibilityElement(children: .combine)
    }
}
