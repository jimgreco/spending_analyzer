import Foundation
import LocalAuthentication
import Observation

/// Face ID / passcode lock. The app starts locked and locks again whenever it
/// goes to the background.
@MainActor
@Observable
final class AppLock {
    enum Outcome: Equatable {
        case unlocked
        case cancelled
        /// This iPhone has no passcode, so there is nothing to check against.
        case noPasscode
        case unavailable(String)
    }

    private(set) var isLocked: Bool
    private(set) var isAuthenticating = false
    private(set) var message: String?
    /// One automatic Face ID prompt per lock. Cancelling it leaves the Unlock
    /// button, instead of prompting again each time the app becomes active
    /// (the system prompt itself makes the app inactive and active again).
    private var autoUnlockPending = true
    private let isEnabled: Bool
    private let authenticate: () async -> Outcome

    init(isEnabled: Bool = !AppLock.isDemo, authenticate: @escaping () async -> Outcome = AppLock.askDeviceOwner) {
        self.isEnabled = isEnabled
        self.authenticate = authenticate
        isLocked = isEnabled
    }

    /// `-demo` shows made-up data for screenshots, so it needs no lock. Never in release builds.
    nonisolated static var isDemo: Bool {
        #if DEBUG
        return ProcessInfo.processInfo.arguments.contains("-demo")
        #else
        return false
        #endif
    }

    func lock() {
        guard isEnabled else { return }
        if !isLocked { message = nil }
        isLocked = true
        autoUnlockPending = true
    }

    /// Prompts for Face ID without a tap, once per lock.
    func unlockAutomaticallyIfNeeded() async {
        guard isLocked, autoUnlockPending else { return }
        autoUnlockPending = false
        await unlock()
    }

    func unlock() async {
        guard isLocked, !isAuthenticating else { return }
        isAuthenticating = true
        defer { isAuthenticating = false }
        switch await authenticate() {
        case .unlocked, .noPasscode:
            isLocked = false
            message = nil
        case .cancelled:
            message = nil // the lock screen offers to try again
        case .unavailable(let reason):
            message = reason
        }
    }

    nonisolated static func askDeviceOwner() async -> Outcome {
        let context = LAContext()
        context.localizedFallbackTitle = "Use Passcode"
        var error: NSError?
        guard context.canEvaluatePolicy(.deviceOwnerAuthentication, error: &error) else {
            if (error as? LAError)?.code == .passcodeNotSet { return .noPasscode }
            return .unavailable(error?.localizedDescription ?? "Face ID isn't available right now. Try again.")
        }
        do {
            return try await context.evaluatePolicy(.deviceOwnerAuthentication, localizedReason: "Unlock your spending")
                ? .unlocked : .cancelled
        } catch {
            return .cancelled
        }
    }
}
