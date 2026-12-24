import SwiftUI

@main
struct SpendingApp: App {
    @State private var session = Session()
    @State private var lock = AppLock()

    var body: some Scene {
        WindowGroup {
            RootView()
                .environment(session)
                .environment(lock)
                .task { await session.restore() }
        }
    }
}

struct RootView: View {
    @Environment(Session.self) private var session
    @Environment(AppLock.self) private var lock
    @Environment(\.scenePhase) private var scenePhase
    @State private var openError: String?
    @State private var shield = ShieldWindow()

    private var isSignedIn: Bool { session.user != nil }

    /// Hides the ledger in the app switcher as well as while locked. The sign-in
    /// sheet makes the app inactive, so there is no cover before sign-in.
    private var shieldVisible: Bool { isSignedIn && (scenePhase != .active || lock.isLocked) }

    var body: some View {
        Group {
            switch session.phase {
            case .restoring: ProgressView()
            case .signedOut: SignInView()
            case .signedIn: MainView()
            }
        }
        .onOpenURL { url in
            guard url.isFileURL else { return }
            if let user = session.user, !user.canEdit {
                openError = "Your access is read-only, so you can't import statements."
                return
            }
            do {
                session.incomingFiles.append(try StatementFile(url: url))
                session.tab = .add
            } catch {
                openError = error.localizedDescription
            }
        }
        .errorAlert($openError)
        .onChange(of: scenePhase) { _, phase in
            if phase == .background { lock.lock() }
        }
        // Signing in and restoring finish after the app is already active, so
        // both changes can be the one that calls for Face ID.
        .onChange(of: isSignedIn && scenePhase == .active, initial: true) { _, ready in
            if ready { Task { await lock.unlockAutomaticallyIfNeeded() } }
        }
        .onChange(of: shieldVisible, initial: true) { _, visible in
            shield.setVisible(visible) { ShieldView().environment(lock) }
        }
    }
}

struct MainView: View {
    @Environment(Session.self) private var session
    @Environment(\.scenePhase) private var scenePhase
    @State private var leftAt: Date?

    var body: some View {
        @Bindable var session = session
        TabView(selection: $session.tab) {
            Tab("Overview", systemImage: "chart.bar.fill", value: Session.AppTab.overview) {
                NavigationStack { OverviewView() }
            }
            Tab("Transactions", systemImage: "list.bullet", value: Session.AppTab.transactions) {
                NavigationStack { TransactionsView() }
            }
            Tab("Review", systemImage: "checkmark.circle", value: Session.AppTab.review) {
                NavigationStack { ReviewView() }
            }
            .badge(session.reviewCount)
            Tab("Import", systemImage: "square.and.arrow.down", value: Session.AppTab.add) {
                NavigationStack { ImportView() }
            }
        }
        .task { await session.refreshLookups() }
        .onChange(of: scenePhase) { _, phase in
            if phase == .background { leftAt = .now }
            guard phase == .active, let left = leftAt else { return }
            leftAt = nil
            // After a while away, pick up bank syncs and edits made on the web. A
            // quick switch to another app keeps your place in the list.
            if Date.now.timeIntervalSince(left) > 300 { session.dataChanged() }
        }
    }
}

struct SignInView: View {
    @Environment(Session.self) private var session
    @State private var error: String?
    @State private var working = false

    var body: some View {
        VStack(spacing: 24) {
            Spacer()
            Image(systemName: "chart.bar.xaxis")
                .font(.system(size: 64))
                .foregroundStyle(.tint)
                .accessibilityHidden(true)
            VStack(spacing: 8) {
                Text("Spending").font(.largeTitle.bold())
                Text("See where the money goes and sort new transactions.")
                    .multilineTextAlignment(.center)
                    .foregroundStyle(.secondary)
            }
            Spacer()
            if let error {
                Text(error).font(.footnote).foregroundStyle(.red).multilineTextAlignment(.center)
            }
            Button {
                Task {
                    working = true
                    defer { working = false }
                    error = nil
                    do { try await session.signIn() } catch let failure { error = failure.localizedDescription }
                }
            } label: {
                Text("Sign in with Google")
                    .font(.title3.weight(.medium))
                    .frame(maxWidth: .infinity, minHeight: 44)
            }
            .buttonStyle(.borderedProminent)
            .tint(.buttonFill)
            .disabled(working)
        }
        .padding(32)
    }
}

struct AccountView: View {
    @Environment(Session.self) private var session
    @Environment(\.dismiss) private var dismiss

    var body: some View {
        NavigationStack {
            Form {
                if let user = session.user {
                    Section("Signed in as") {
                        LabeledContent(user.name ?? "Name", value: user.email)
                        if !user.canEdit { Text("You can look, but not change anything.").foregroundStyle(.secondary) }
                    }
                }
                Section {
                    Link("Open the website", destination: session.baseURL)
                } footer: {
                    Text("Use the website to connect banks, edit the category list and manage who has access.")
                }
                Section {
                    Button("Sign Out", role: .destructive) { session.signOut() }
                } footer: {
                    Text("Version \(info("CFBundleShortVersionString")) (\(info("CFBundleVersion"))) \(info("GitCommitHash"))")
                }
            }
            .navigationTitle("Account")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .confirmationAction) { Button("Done") { dismiss() } }
            }
        }
    }

    private func info(_ key: String) -> String { Bundle.main.object(forInfoDictionaryKey: key) as? String ?? "" }
}

extension Color {
    /// Filled buttons in both appearances: the dark mode accent is too light for white text.
    static let buttonFill = Color(red: 0x54 / 255, green: 0x57 / 255, blue: 0xE5 / 255)
}

extension View {
    /// An OK-only alert shown while `message` is set.
    func errorAlert(_ message: Binding<String?>) -> some View {
        alert("Something went wrong", isPresented: Binding(
            get: { message.wrappedValue != nil }, set: { if !$0 { message.wrappedValue = nil } }
        )) {
            Button("OK") {}
        } message: {
            Text(message.wrappedValue ?? "")
        }
    }
}

extension Error {
    /// Text to show the user, or nil for a request that was only superseded.
    var userMessage: String? { self is CancellationError ? nil : localizedDescription }
}
