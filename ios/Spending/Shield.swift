import SwiftUI
import UIKit

/// A window above the rest of the app, open sheets included, that shows the
/// lock screen or the app-switcher cover. Covering only the root view would
/// leave an open sheet visible, and swapping the root view for the lock screen
/// would lose your place.
@MainActor
final class ShieldWindow {
    private var window: UIWindow?
    private weak var previousKeyWindow: UIWindow?

    func setVisible(_ visible: Bool, content: () -> some View) {
        if visible {
            guard window?.isHidden != false else { return }
            if window == nil {
                guard let scene = UIApplication.shared.connectedScenes
                    .compactMap({ $0 as? UIWindowScene }).first else { return }
                let window = UIWindow(windowScene: scene)
                window.windowLevel = .alert + 1
                let host = UIHostingController(rootView: content())
                host.view.backgroundColor = .systemBackground
                window.rootViewController = host
                self.window = window
            }
            previousKeyWindow = window?.windowScene?.windows.first(where: \.isKeyWindow)
            window?.makeKeyAndVisible()
        } else if let window, !window.isHidden {
            window.isHidden = true
            previousKeyWindow?.makeKey()
        }
    }
}

struct ShieldView: View {
    @Environment(AppLock.self) private var lock

    var body: some View {
        if lock.isLocked { LockView() } else { PrivacyCover() }
    }
}

struct PrivacyCover: View {
    var body: some View {
        ZStack {
            Rectangle().fill(.background)
            Image(systemName: "chart.bar.xaxis").font(.system(size: 48)).foregroundStyle(.secondary)
        }
        .ignoresSafeArea()
        .accessibilityHidden(true)
    }
}

struct LockView: View {
    @Environment(AppLock.self) private var lock

    var body: some View {
        VStack(spacing: 20) {
            Spacer()
            Image(systemName: "lock.fill")
                .font(.system(size: 48))
                .foregroundStyle(.secondary)
                .accessibilityHidden(true)
            Text("Spending is locked").font(.title2.bold())
            if let message = lock.message {
                Text(message).font(.footnote).foregroundStyle(.secondary).multilineTextAlignment(.center)
            }
            Button {
                Task { await lock.unlock() }
            } label: {
                Label("Unlock", systemImage: "faceid").frame(maxWidth: .infinity)
            }
            .buttonStyle(.borderedProminent)
            .controlSize(.large)
            .tint(.buttonFill)
            .disabled(lock.isAuthenticating)
            Spacer()
        }
        .padding(32)
    }
}
