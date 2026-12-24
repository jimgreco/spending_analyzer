import SwiftUI
import UniformTypeIdentifiers

/// Statement uploads and connected banks.
struct ImportView: View {
    @Environment(Session.self) private var session
    @State private var jobs: [UploadJob] = []
    @State private var banks: BankStatus?
    @State private var loaded = false
    @State private var choosesFile = false
    @State private var uploading = false
    @State private var error: String?
    @State private var loadError: String?
    @State private var pollID = 0

    var body: some View {
        @Bindable var session = session
        List {
            if session.canEdit {
                Section {
                    Button { choosesFile = true } label: {
                        if uploading {
                            HStack { ProgressView(); Text("Uploading…") }
                        } else {
                            Label("Import a Statement", systemImage: "doc.badge.plus")
                        }
                    }
                    .disabled(uploading)
                } footer: {
                    Text("PDF or CSV. You can also share a statement to Spending from another app.")
                }
            }
            if let loadError { Section { Label(loadError, systemImage: "wifi.exclamationmark").foregroundStyle(.orange) } }
            if let banks, banks.enabled, !banks.items.isEmpty {
                Section("Banks") { ForEach(banks.items) { bankRow($0) } }
            }
            Section("Recent imports") {
                if jobs.isEmpty, loaded { Text("No imports yet.").foregroundStyle(.secondary) }
                ForEach(jobs) { job in
                    HStack {
                        VStack(alignment: .leading, spacing: 2) {
                            Text(job.filename).lineLimit(1).truncationMode(.middle)
                            Text(job.summary).font(.caption).foregroundStyle(job.failed ? AnyShapeStyle(.red) : AnyShapeStyle(.secondary))
                        }
                        Spacer()
                        if job.isRunning { ProgressView() }
                    }
                }
            }
        }
        .navigationTitle("Import")
        .fileImporter(isPresented: $choosesFile, allowedContentTypes: [.pdf, .commaSeparatedText], allowsMultipleSelection: true) { result in
            do { upload(try result.get().map(StatementFile.init(url:))) } catch { self.error = error.userMessage }
        }
        .confirmationDialog(incomingTitle, isPresented: Binding(
            get: { !session.incomingFiles.isEmpty && session.canEdit && !uploading },
            set: { if !$0 { session.incomingFiles = [] } }
        ), titleVisibility: .visible, presenting: session.incomingFiles) { files in
            Button("Import") { upload(files) }
        }
        .refreshable { await load() }
        .task(id: pollID) { await poll() }
        .errorAlert($error)
    }

    private var incomingTitle: String {
        session.incomingFiles.count == 1 ? "Import \(session.incomingFiles[0].name)?" : "Import \(session.incomingFiles.count) statements?"
    }

    private func bankRow(_ item: BankStatus.Item) -> some View {
        HStack {
            VStack(alignment: .leading, spacing: 2) {
                Text(item.institutionName ?? "Bank")
                Text(bankSummary(item)).font(.caption)
                    .foregroundStyle(item.status == "ok" ? AnyShapeStyle(.secondary) : AnyShapeStyle(.orange))
            }
            Spacer()
            if item.syncing {
                ProgressView()
            } else if item.status == "login_required" {
                Link("Fix on web", destination: session.baseURL.appending(path: "/").appending(fragment: "banks")).font(.subheadline)
            } else if session.canEdit {
                Button("Sync") {
                    Task {
                        do { try await session.syncBank(item.id); pollID += 1 } catch { self.error = error.userMessage }
                    }
                }
                .buttonStyle(.bordered)
            }
        }
    }

    private func bankSummary(_ item: BankStatus.Item) -> String {
        if item.syncing { return "Syncing…" }
        if item.status == "login_required" { return "Needs you to sign in to the bank again" }
        if item.status != "ok" { return item.lastResult?.message ?? "The last sync failed" }
        guard let synced = item.lastSyncedAt.flatMap(Self.timestamp) else { return "Not synced yet" }
        return "Synced " + synced.formatted(.relative(presentation: .named))
    }

    /// Python's isoformat, with or without fractional seconds.
    nonisolated static func timestamp(_ text: String) -> Date? {
        let whole = text.replacingOccurrences(of: #"\.\d+"#, with: "", options: .regularExpression)
        return ISO8601DateFormatter().date(from: whole)
    }

    private func upload(_ files: [StatementFile]) {
        guard !files.isEmpty else { return }
        session.incomingFiles = []
        uploading = true
        Task {
            defer { uploading = false }
            do {
                try await session.upload(files)
                pollID += 1
            } catch {
                self.error = error.userMessage
            }
        }
    }

    private func load() async {
        do {
            async let jobs = session.uploadJobs()
            async let banks = session.banks()
            (self.jobs, self.banks) = try await (jobs, banks)
            loaded = true
            loadError = nil
        } catch {
            if let message = error.userMessage { loadError = message }
        }
    }

    private var isBusy: Bool { jobs.contains(where: \.isRunning) || (banks?.items.contains(where: \.syncing) ?? false) }

    /// Follows running imports and syncs until they finish, while this screen is showing.
    private func poll() async {
        await load()
        guard isBusy else { return }
        while isBusy, !Task.isCancelled {
            try? await Task.sleep(for: .seconds(3))
            if Task.isCancelled { return }
            await load()
        }
        if !Task.isCancelled { session.dataChanged() }
    }
}

private extension URL {
    func appending(fragment: String) -> URL {
        var components = URLComponents(url: self, resolvingAgainstBaseURL: false)
        components?.fragment = fragment
        return components?.url ?? self
    }
}
