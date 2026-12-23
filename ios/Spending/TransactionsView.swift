import SwiftUI

/// Pages of transactions for one filter.
@MainActor
@Observable
final class TransactionList {
    private(set) var rows: [Transaction] = []
    private(set) var total = 0
    private(set) var isLoading = false
    private(set) var hasLoaded = false
    var error: String?
    private var nextPage: Int? = 1
    private var generation = 0

    var hasMore: Bool { nextPage != nil }
    /// Changes with every page, so the loading row at the end appears anew.
    var moreID: String { "more-\(rows.count)-\(nextPage ?? 0)" }
    nonisolated static let pageSize = 100

    func reload(_ filter: TransactionFilter, session: Session) async {
        generation += 1
        nextPage = 1
        isLoading = false
        await loadPage(filter, session: session)
    }

    func loadMore(_ filter: TransactionFilter, session: Session) async {
        guard !isLoading, hasLoaded, error == nil else { return }
        await loadPage(filter, session: session)
    }

    private func loadPage(_ filter: TransactionFilter, session: Session) async {
        guard let page = nextPage else { return }
        let started = generation
        isLoading = true
        do {
            let result = try await session.transactions(filter, page: page)
            guard started == generation else { return }
            // Rows can shift between pages while new ones arrive; keep each once.
            let known = page == 1 ? [] : Set(rows.map(\.id))
            rows = (page == 1 ? [] : rows) + result.transactions.filter { !known.contains($0.id) }
            total = result.total
            nextPage = page < result.pages ? page + 1 : nil
            error = nil
            hasLoaded = true
        } catch {
            guard started == generation else { return }
            if let message = error.userMessage { self.error = message }
        }
        isLoading = false
    }

    func replace(_ transaction: Transaction) {
        if let index = rows.firstIndex(where: { $0.id == transaction.id }) { rows[index] = transaction }
    }

    func remove(_ id: Int) {
        guard let index = rows.firstIndex(where: { $0.id == id }) else { return }
        rows.remove(at: index)
        total -= 1
        // The server's pages moved up; step back so nothing is skipped.
        if nextPage != nil { nextPage = rows.count / Self.pageSize + 1 }
    }

    /// Consecutive rows that share a date.
    var days: [(date: String, rows: [Transaction])] {
        var days: [(date: String, rows: [Transaction])] = []
        for row in rows {
            if days.last?.date == row.date { days[days.count - 1].rows.append(row) } else { days.append((row.date, [row])) }
        }
        return days
    }
}

struct TransactionsView: View {
    @Environment(Session.self) private var session
    @State private var filter: TransactionFilter
    @State private var list = TransactionList()
    @State private var loaded: LoadKey?
    @State private var showsFilters = false
    @State private var actionError: String?
    private let title: String

    private struct LoadKey: Hashable { let filter: TransactionFilter; let version: Int }

    init(filter: TransactionFilter = TransactionFilter()) {
        _filter = State(initialValue: filter)
        title = filter.tag.map(TagName.label) ?? filter.source ?? "Transactions"
    }

    var body: some View {
        List {
            if filter.activeCount > 0 { Section { filterSummary } }
            ForEach(list.days, id: \.date) { day in
                Section(Day.date(day.date)?.formatted(.dateTime.weekday(.abbreviated).month().day().year()) ?? day.date) {
                    ForEach(day.rows) { transaction in row(transaction) }
                }
            }
            if list.hasMore && list.hasLoaded && list.error == nil {
                ProgressView().frame(maxWidth: .infinity)
                    .onAppear { Task { await list.loadMore(filter, session: session) } }
                    .id(list.moreID)
            }
        }
        .listSectionSpacing(.compact)
        .overlay { emptyState }
        .navigationTitle(title)
        .searchable(text: $filter.search, prompt: "Search descriptions")
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                Button("Filters", systemImage: filter.activeCount > 0 ? "line.3.horizontal.decrease.circle.fill" : "line.3.horizontal.decrease.circle") {
                    showsFilters = true
                }
            }
        }
        .sheet(isPresented: $showsFilters) { FilterView(filter: $filter) }
        .refreshable { await list.reload(filter, session: session) }
        .task(id: LoadKey(filter: filter, version: session.dataVersion)) { await reloadIfNeeded() }
        .errorAlert($actionError)
    }

    private func row(_ transaction: Transaction) -> some View {
        NavigationLink {
            TransactionDetailView(transaction: transaction) { changed in
                if changed.status == filter.status || filter.status == "review" { list.replace(changed) } else { list.remove(changed.id) }
                loaded = LoadKey(filter: filter, version: session.dataVersion)
            }
        } label: {
            TransactionRow(transaction: transaction)
        }
        .swipeActions {
            if session.canEdit {
                if transaction.status == "active" {
                    Button("Delete", systemImage: "trash", role: .destructive) {
                        change(transaction) { try await session.delete(transaction.id) }
                    }
                } else {
                    Button("Restore", systemImage: "arrow.uturn.backward") {
                        change(transaction) { try await session.restoreDeleted(transaction.id) }
                    }
                    .tint(.green)
                }
            }
        }
    }

    private var filterSummary: some View {
        HStack {
            VStack(alignment: .leading, spacing: 2) {
                Text(summaryText).font(.subheadline)
                if list.hasLoaded { Text("\(list.total) transactions").font(.caption).foregroundStyle(.secondary) }
            }
            Spacer()
            Button("Clear") { filter = TransactionFilter(search: filter.search) }.font(.subheadline)
        }
    }

    private var summaryText: String {
        var parts: [String] = []
        if filter.period != .all { parts.append(filter.period.label()) }
        if let tag = filter.tag { parts.append(TagName.label(tag)) }
        if let source = filter.source { parts.append(source) }
        if let type = filter.type { parts.append(type == "unreviewed" ? "No type" : type.capitalized) }
        if filter.status != "active" { parts.append(FilterView.statusLabel(filter.status)) }
        return parts.joined(separator: " · ")
    }

    @ViewBuilder
    private var emptyState: some View {
        if list.rows.isEmpty {
            if let error = list.error {
                ContentUnavailableView {
                    Label("Couldn't load transactions", systemImage: "wifi.exclamationmark")
                } description: {
                    Text(error)
                } actions: {
                    Button("Try Again") { Task { await list.reload(filter, session: session) } }
                }
            } else if !list.hasLoaded {
                ProgressView()
            } else if filter.activeCount == 0, !filter.search.isEmpty {
                ContentUnavailableView.search(text: filter.search)
            } else {
                ContentUnavailableView("No transactions", systemImage: "tray", description: Text("Nothing matches here."))
            }
        }
    }

    private func reloadIfNeeded() async {
        let key = LoadKey(filter: filter, version: session.dataVersion)
        guard loaded != key else { return }
        if let loaded, loaded.filter.search != filter.search {
            // Wait for a pause in typing; a newer keystroke cancels this task.
            try? await Task.sleep(for: .milliseconds(300))
            guard !Task.isCancelled else { return }
        }
        await list.reload(filter, session: session)
        if !Task.isCancelled, list.error == nil { loaded = key }
    }

    private func change(_ transaction: Transaction, _ action: @escaping () async throws -> Void) {
        Task {
            do {
                try await action()
                withAnimation { list.remove(transaction.id) }
                loaded = LoadKey(filter: filter, version: session.dataChanged())
            } catch {
                actionError = error.userMessage
            }
        }
    }
}

struct TransactionRow: View {
    let transaction: Transaction

    var body: some View {
        HStack(alignment: .firstTextBaseline) {
            VStack(alignment: .leading, spacing: 3) {
                Text(transaction.description).lineLimit(1)
                HStack(spacing: 6) {
                    Text(transaction.proposedTag ?? "Uncategorized")
                        .foregroundStyle(transaction.proposedTag == nil ? AnyShapeStyle(.orange) : AnyShapeStyle(.tint))
                    if transaction.needsReview {
                        Image(systemName: "questionmark.circle.fill").foregroundStyle(.orange)
                            .accessibilityLabel("Needs review")
                    }
                    if let source = transaction.source, !source.isEmpty { Text(source).foregroundStyle(.secondary) }
                }
                .font(.caption)
                .lineLimit(1)
            }
            Spacer(minLength: 12)
            AmountText(amount: transaction.amount)
        }
    }
}

struct AmountText: View {
    let amount: Double

    var body: some View {
        Text(Money.signed(amount))
            .monospacedDigit()
            .foregroundStyle(amount < 0 ? AnyShapeStyle(.green) : AnyShapeStyle(.primary))
    }
}

struct FilterView: View {
    @Environment(Session.self) private var session
    @Environment(\.dismiss) private var dismiss
    @Binding var filter: TransactionFilter

    static func statusLabel(_ status: String) -> String {
        switch status {
        case "review": "Needs review"
        case "deleted": "Deleted"
        case "deduped": "Duplicates"
        default: "Active"
        }
    }

    var body: some View {
        NavigationStack {
            Form {
                Picker("Period", selection: $filter.period) {
                    Text(Period.all.label()).tag(Period.all)
                    Text("This month").tag(Period.current())
                    Text("Last month").tag(Period.previousMonth())
                    if !presets.contains(filter.period) { Text(filter.period.label()).tag(filter.period) }
                    Text(Period.last3Months.label()).tag(Period.last3Months)
                    Text(Period.yearToDate.label()).tag(Period.yearToDate)
                    Text(Period.last12Months.label()).tag(Period.last12Months)
                }
                NavigationLink {
                    TagPicker(title: "Category", selected: filter.tag.map { [$0] } ?? [], noneLabel: "Any category",
                              includesUncategorized: true, allowsNew: false) { filter.tag = $0 }
                } label: {
                    LabeledContent("Category", value: filter.tag.map(TagName.label) ?? "Any")
                }
                Picker("Card or account", selection: $filter.source) {
                    Text("Any").tag(String?.none)
                    ForEach(sources, id: \.self) { Text($0).tag(String?.some($0)) }
                }
                Picker("Type", selection: $filter.type) {
                    Text("Any").tag(String?.none)
                    ForEach(TransactionType.allCases) { Text($0.label).tag(String?.some($0.rawValue)) }
                    Text("No type").tag(String?.some("unreviewed"))
                }
                Picker("Show", selection: $filter.status) {
                    ForEach(["active", "review", "deleted", "deduped"], id: \.self) { Text(Self.statusLabel($0)).tag($0) }
                }
            }
            .navigationTitle("Filters")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Clear") { filter = TransactionFilter(search: filter.search) }.disabled(filter.activeCount == 0)
                }
                ToolbarItem(placement: .confirmationAction) { Button("Done") { dismiss() } }
            }
        }
        .presentationDetents([.medium, .large])
    }

    private var presets: [Period] {
        [.all, .current(), .previousMonth(), .last3Months, .yearToDate, .last12Months]
    }

    /// Keeps the current choice listed even before the account list has loaded.
    private var sources: [String] {
        guard let source = filter.source, !session.sources.contains(source) else { return session.sources }
        return session.sources + [source]
    }
}
