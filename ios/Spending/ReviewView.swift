import SwiftUI

/// New transactions whose category needs a yes, a no or a different answer.
struct ReviewView: View {
    @Environment(Session.self) private var session
    @State private var list = TransactionList()
    @State private var loadedVersion: Int?
    @State private var working: Set<Int> = []
    @State private var choosing: Transaction?
    @State private var confirmsAcceptAll = false
    @State private var error: String?
    @State private var accepted = 0

    private let filter = TransactionFilter(status: "review")

    var body: some View {
        List {
            ForEach(list.rows) { transaction in
                ReviewRow(transaction: transaction, isWorking: working.contains(transaction.id), canEdit: session.canEdit,
                          onAccept: { accept([transaction.id]) }, onChoose: { choosing = transaction })
                    .swipeActions(edge: .leading) {
                        if session.canEdit {
                            Button("Accept", systemImage: "checkmark") { accept([transaction.id]) }.tint(.green)
                        }
                    }
                    .swipeActions(edge: .trailing) {
                        if session.canEdit {
                            Button("Reject", systemImage: "xmark") {
                                settle([transaction.id]) { try await session.review(transaction.id, category: nil, tags: []) }
                            }
                            .tint(.red)
                        }
                    }
            }
            if list.hasMore && list.hasLoaded && list.error == nil {
                ProgressView().frame(maxWidth: .infinity)
                    .onAppear { Task { await list.loadMore(filter, session: session) } }
                    .id(list.moreID)
            }
        }
        .overlay { emptyState }
        .navigationTitle("Review")
        .toolbar {
            if session.canEdit, list.rows.count > 1 {
                ToolbarItem(placement: .topBarTrailing) { Button("Accept All") { confirmsAcceptAll = true } }
            }
        }
        .confirmationDialog("Accept \(list.rows.count) suggested categories?", isPresented: $confirmsAcceptAll, titleVisibility: .visible) {
            Button("Accept \(list.rows.count)") { accept(list.rows.map(\.id)) }
        } message: {
            Text("Future imports learn from what you accept.")
        }
        .sheet(item: $choosing) { transaction in
            NavigationStack {
                TagPicker(title: "Category", selected: transaction.proposedTag.map { [$0] } ?? [], noneLabel: nil,
                          includesUncategorized: false, allowsNew: true) { name in
                    settle([transaction.id]) {
                        try await session.review(transaction.id, category: name, tags: transaction.otherTags)
                    }
                }
            }
        }
        .refreshable { await list.reload(filter, session: session) }
        .task(id: session.dataVersion) {
            guard loadedVersion != session.dataVersion else { return }
            let version = session.dataVersion
            await list.reload(filter, session: session)
            if !Task.isCancelled, list.error == nil { loadedVersion = version }
        }
        .sensoryFeedback(.success, trigger: accepted)
        .errorAlert($error)
    }

    @ViewBuilder
    private var emptyState: some View {
        if list.rows.isEmpty {
            if let error = list.error {
                ContentUnavailableView {
                    Label("Couldn't load your review list", systemImage: "wifi.exclamationmark")
                } description: {
                    Text(error)
                } actions: {
                    Button("Try Again") { Task { await list.reload(filter, session: session) } }
                }
            } else if list.hasLoaded {
                ContentUnavailableView("All caught up", systemImage: "checkmark.circle",
                                       description: Text("New transactions that need a look show up here."))
            } else {
                ProgressView()
            }
        }
    }

    private func accept(_ ids: [Int]) { settle(ids) { try await session.acceptReviews(ids) } }

    private func settle(_ ids: [Int], _ action: @escaping () async throws -> Void) {
        guard working.isDisjoint(with: ids) else { return }
        working.formUnion(ids)
        Task {
            defer { working.subtract(ids) }
            do {
                try await action()
                withAnimation { ids.forEach { list.remove($0) } }
                accepted += 1
                let more = list.rows.isEmpty && list.hasMore
                let version = session.dataChanged()
                // With another page waiting, let the version change trigger a reload.
                if !more { loadedVersion = version }
            } catch {
                self.error = error.userMessage
            }
        }
    }
}

private struct ReviewRow: View {
    @Environment(\.dynamicTypeSize) private var typeSize
    let transaction: Transaction
    let isWorking: Bool
    let canEdit: Bool
    let onAccept: () -> Void
    let onChoose: () -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            HStack(alignment: .firstTextBaseline) {
                Text(transaction.description).font(.headline).lineLimit(typeSize.isAccessibilitySize ? nil : 2)
                Spacer(minLength: 12)
                AmountText(amount: transaction.amount)
            }
            Text([Day.date(transaction.date)?.formatted(.dateTime.month().day()), transaction.source]
                .compactMap { $0 }.filter { !$0.isEmpty }.joined(separator: " · "))
                .font(.subheadline).foregroundStyle(.secondary)
            if let reason = transaction.categorizationReason, !reason.isEmpty {
                Text(reason).font(.footnote).foregroundStyle(.secondary)
            }
            HStack {
                Button(action: onChoose) {
                    HStack(spacing: 4) {
                        Text(transaction.proposedTag ?? "Choose category").lineLimit(1)
                        Image(systemName: "chevron.up.chevron.down").font(.caption2)
                    }
                }
                .buttonStyle(.bordered)
                ForEach(transaction.otherTags.prefix(2), id: \.self) { tag in
                    Text(tag).font(.caption).foregroundStyle(.secondary).lineLimit(1)
                }
                Spacer()
                if isWorking {
                    ProgressView()
                } else {
                    Button("Accept", action: onAccept)
                        .buttonStyle(.borderedProminent)
                        .tint(.buttonFill)
                        .disabled(transaction.proposedTag == nil)
                }
            }
            .disabled(isWorking || !canEdit)
        }
        .padding(.vertical, 4)
    }
}
