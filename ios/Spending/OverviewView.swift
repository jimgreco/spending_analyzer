import Charts
import SwiftUI

struct OverviewView: View {
    @Environment(Session.self) private var session
    @Environment(\.dynamicTypeSize) private var typeSize
    @State private var period = Period.current()
    @State private var stats: Stats?
    @State private var comparison: (span: DateSpan, total: Double, count: Int)?
    @State private var months: [MonthBar] = []
    @State private var expanded: Set<String> = []
    @State private var error: String?
    @State private var showsAccount = false

    /// Reload when the period changes or transactions change anywhere in the app.
    private struct LoadKey: Hashable { let period: Period; let version: Int }

    var body: some View {
        List {
            Section { headline }
            Section("Monthly spending") { chart }
            if let stats {
                Section("Categories") {
                    if stats.categories.isEmpty {
                        Text("No spending in this period.").foregroundStyle(.secondary)
                    }
                    let largest = max(stats.categories.first?.total ?? 0, 1)
                    ForEach(stats.categories) { category in
                        categoryRows(category, largest: largest)
                    }
                }
                if stats.bySource.count > 1 {
                    Section("Cards and accounts") {
                        ForEach(stats.bySource.filter { !($0.source ?? "").isEmpty }, id: \.source) { row in
                            NavigationLink(value: TransactionFilter(period: period, source: row.source)) {
                                LabeledContent(row.source ?? "") { Text(Money.exact(row.total)).monospacedDigit() }
                            }
                        }
                    }
                }
            }
        }
        .navigationTitle("Spending")
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                Button("Account", systemImage: "person.crop.circle") { showsAccount = true }
            }
        }
        .sheet(isPresented: $showsAccount) { AccountView() }
        .navigationDestination(for: TransactionFilter.self) { TransactionsView(filter: $0) }
        .refreshable { await load(); await session.refreshLookups() }
        .task(id: LoadKey(period: period, version: session.dataVersion)) { await load() }
    }

    // MARK: Headline

    private var headline: some View {
        VStack(alignment: .leading, spacing: 6) {
            HStack {
                periodMenu
                Spacer()
                if period.monthStart != nil {
                    stepper("Previous month", "chevron.left", by: -1)
                    stepper("Next month", "chevron.right", by: 1).disabled(period == .current())
                }
            }
            Text(stats.map { Money.exact($0.total) } ?? "$—")
                .font(.system(.largeTitle, design: .rounded, weight: .bold))
                .monospacedDigit()
                .contentTransition(.numericText())
                .minimumScaleFactor(0.6)
                .lineLimit(1)
            if let error {
                Label(error, systemImage: "wifi.exclamationmark").font(.subheadline).foregroundStyle(.orange)
            } else if let stats {
                Text(comparisonText(stats)).font(.subheadline).foregroundStyle(.secondary)
            }
        }
        .padding(.vertical, 4)
    }

    private var periodMenu: some View {
        Menu {
            Picker("Period", selection: $period) {
                Text("This month").tag(Period.current())
                Text("Last month").tag(Period.previousMonth())
                Text(Period.last3Months.label()).tag(Period.last3Months)
                Text(Period.yearToDate.label()).tag(Period.yearToDate)
                Text(Period.last12Months.label()).tag(Period.last12Months)
                Text(Period.all.label()).tag(Period.all)
            }
        } label: {
            HStack(spacing: 4) {
                Text(period.label()).font(.headline)
                Image(systemName: "chevron.up.chevron.down").font(.caption)
            }
        }
    }

    private func stepper(_ title: String, _ image: String, by amount: Int) -> some View {
        Button(title, systemImage: image) { period = period.shifted(months: amount) }
            .labelStyle(.iconOnly)
            .buttonStyle(.bordered)
            .buttonBorderShape(.circle)
    }

    private func comparisonText(_ stats: Stats) -> String {
        let count = "\(stats.count) transaction\(stats.count == 1 ? "" : "s")"
        guard let comparison, comparison.count > 0 else { return count }
        let difference = stats.total - comparison.total
        let span = comparison.span.label
        if abs(difference) < 0.005 { return "\(count) · same as \(span)" }
        return "\(count) · \(Money.rounded(abs(difference))) \(difference > 0 ? "more" : "less") than \(span)"
    }

    // MARK: Chart

    private var chart: some View {
        Chart(months) { bar in
            BarMark(x: .value("Month", bar.key), y: .value("Spent", bar.total))
                .foregroundStyle(Color.accentColor.opacity(isSelected(bar) ? 1 : 0.35))
                .cornerRadius(3)
                .accessibilityLabel(bar.start.formatted(.dateTime.month(.wide).year()))
                .accessibilityValue(Money.rounded(bar.total))
        }
        .chartXAxis {
            AxisMarks { value in
                AxisValueLabel {
                    if let key = value.as(String.self), let date = Day.date(key) {
                        Text(date.formatted(.dateTime.month(.narrow)))
                    }
                }
            }
        }
        .chartYAxis {
            AxisMarks(values: .automatic(desiredCount: 3)) { value in
                AxisGridLine()
                AxisValueLabel {
                    if let amount = value.as(Double.self) {
                        Text(amount.formatted(.currency(code: "USD").notation(.compactName).precision(.fractionLength(0...1))))
                    }
                }
            }
        }
        .chartOverlay { proxy in
            GeometryReader { geometry in
                Rectangle().fill(.clear).contentShape(Rectangle())
                    .onTapGesture { location in
                        guard let frame = proxy.plotFrame else { return }
                        let x = location.x - geometry[frame].origin.x
                        if let key = proxy.value(atX: x, as: String.self), let date = Day.date(key) {
                            period = .containing(date)
                        }
                    }
            }
        }
        .frame(height: 170)
        .padding(.vertical, 6)
    }

    private func isSelected(_ bar: MonthBar) -> Bool {
        let span = period.span()
        guard let from = span.from, let to = span.to else { return true }
        return bar.start >= Day.monthStart(from) && bar.start <= to
    }

    // MARK: Categories

    @ViewBuilder
    private func categoryRows(_ category: Stats.Category, largest: Double) -> some View {
        categoryRow(category, largest: largest, isChild: false)
        if expanded.contains(category.name) {
            ForEach(category.children) { categoryRow($0, largest: largest, isChild: true) }
        }
    }

    private func categoryRow(_ category: Stats.Category, largest: Double, isChild: Bool) -> some View {
        NavigationLink(value: TransactionFilter(period: period, tag: category.name)) {
            VStack(alignment: .leading, spacing: 6) {
                HStack {
                    Text(TagName.label(category.name)).lineLimit(1)
                    if !category.children.isEmpty { expandButton(category) }
                    Spacer()
                    if !typeSize.isAccessibilitySize { categoryAmount(category) }
                }
                if typeSize.isAccessibilitySize { categoryAmount(category) }
                GeometryReader { geometry in
                    Capsule().fill(Color.accentColor.opacity(isChild ? 0.45 : 0.8))
                        .frame(width: max(2, geometry.size.width * min(1, max(0, category.total / largest))))
                }
                .frame(height: 4)
                .accessibilityHidden(true)
            }
            .font(isChild ? .subheadline : .body)
            .padding(.leading, isChild ? 20 : 0)
            .alignmentGuide(.listRowSeparatorLeading) { _ in 0 }
        }
    }

    private func categoryAmount(_ category: Stats.Category) -> some View {
        Text(Money.exact(category.total)).monospacedDigit().lineLimit(1).fixedSize()
    }

    private func expandButton(_ category: Stats.Category) -> some View {
        let isOpen = expanded.contains(category.name)
        return Button {
            withAnimation {
                if isOpen { expanded.remove(category.name) } else { expanded.insert(category.name) }
            }
        } label: {
            HStack(spacing: 4) {
                Image(systemName: isOpen ? "chevron.up" : "chevron.down")
                Text("\(category.children.count)")
            }
            .font(.caption)
        }
        .buttonStyle(.bordered)
        .controlSize(.mini)
        .accessibilityLabel(isOpen ? "Hide subcategories" : "Show \(category.children.count) subcategories")
    }

    // MARK: Loading

    private func load() async {
        let period = self.period
        let historySpan = chartSpan(for: period)
        do {
            async let current = session.stats(period.span())
            async let history = session.stats(historySpan)
            let (now, past) = try await (current, history)
            guard !Task.isCancelled, period == self.period else { return }
            withAnimation {
                stats = now
                comparison = nil
                months = MonthBar.fill(historySpan, with: past.byMonth)
            }
            error = nil
        } catch {
            guard period == self.period, let message = error.userMessage else { return }
            // Never leave another period's total under this period's name.
            stats = nil
            comparison = nil
            self.error = message
            return
        }
        // The comparison is a bonus: without it the total still stands.
        guard let span = period.comparisonSpan(), let before = try? await session.stats(span),
              period == self.period else { return }
        comparison = (span, before.total, before.count)
    }

    /// Twelve months ending now, or ending at an older month being viewed.
    private func chartSpan(for period: Period) -> DateSpan {
        let latest = Day.monthStart(.now)
        var end = latest
        if let start = period.monthStart, start < Day.adding(months: -11, to: latest) { end = start }
        return DateSpan(from: Day.adding(months: -11, to: end), to: Day.monthEnd(end))
    }
}

struct MonthBar: Identifiable, Equatable {
    let start: Date
    let total: Double
    var key: String { Day.monthKey(start) }
    var id: String { key }

    /// One bar per month in the span, with zero for months without spending.
    static func fill(_ span: DateSpan, with totals: [Stats.Month]) -> [MonthBar] {
        guard let from = span.from, let to = span.to else { return [] }
        let byMonth = Dictionary(totals.map { ($0.month, $0.total) }) { first, _ in first }
        var bars: [MonthBar] = []
        var month = Day.monthStart(from)
        while month <= to {
            bars.append(MonthBar(start: month, total: byMonth[Day.monthKey(month)] ?? 0))
            month = Day.adding(months: 1, to: month)
        }
        return bars
    }
}
