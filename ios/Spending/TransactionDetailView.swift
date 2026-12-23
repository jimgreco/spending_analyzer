import SwiftUI

struct TransactionDetailView: View {
    @Environment(Session.self) private var session
    @State private var transaction: Transaction
    /// Tells the list behind this screen about each saved change.
    private let onChange: (Transaction) -> Void

    @State private var saving = false
    @State private var error: String?
    @State private var picker: PickerKind?
    @State private var confirmsDelete = false

    private enum PickerKind: Identifiable { case category, tag; var id: Self { self } }

    init(transaction: Transaction, onChange: @escaping (Transaction) -> Void) {
        _transaction = State(initialValue: transaction)
        self.onChange = onChange
    }

    var body: some View {
        Form {
            Section {
                VStack(alignment: .leading, spacing: 4) {
                    AmountText(amount: transaction.amount)
                        .font(.system(.largeTitle, design: .rounded, weight: .bold))
                    Text(transaction.description).font(.headline).textSelection(.enabled)
                    Text(Day.date(transaction.date)?.formatted(date: .complete, time: .omitted) ?? transaction.date)
                        .foregroundStyle(.secondary)
                }
                .padding(.vertical, 4)
            }
            if transaction.needsReview {
                Section {
                    if let reason = transaction.categorizationReason, !reason.isEmpty { Text(reason) }
                    if session.canEdit {
                        Button("Looks Right", systemImage: "checkmark.circle.fill") {
                            save { try await session.acceptReviews([transaction.id]) }
                        }
                    }
                } header: {
                    Text("Needs review")
                }
            }
            Section {
                Button { picker = .category } label: {
                    LabeledContent("Category") {
                        Text(transaction.proposedTag ?? "Uncategorized")
                        Image(systemName: "chevron.right").font(.caption.bold()).foregroundStyle(.tertiary)
                    }
                }
                .foregroundStyle(.primary)
                Picker("Type", selection: typeBinding) {
                    Text("None").tag(String?.none)
                    ForEach(TransactionType.allCases) { Text($0.label).tag(String?.some($0.rawValue)) }
                }
            } footer: {
                if transaction.typeSource == "tag" { Text("The type comes from the category.") }
            }
            Section("Tags") {
                ForEach(transaction.otherTags, id: \.self) { tag in
                    HStack {
                        Text(tag)
                        Spacer()
                        if session.canEdit {
                            Button("Remove \(tag)", systemImage: "xmark.circle.fill") {
                                let tags = transaction.otherTags.filter { $0 != tag }
                                save { try await session.setTags(tags, of: transaction.id) }
                            }
                            .labelStyle(.iconOnly)
                            .buttonStyle(.borderless)
                            .foregroundStyle(.secondary)
                        }
                    }
                }
                if session.canEdit { Button("Add Tag", systemImage: "plus") { picker = .tag } }
                else if transaction.otherTags.isEmpty { Text("None").foregroundStyle(.secondary) }
            }
            Section("Source") {
                if let source = transaction.source, !source.isEmpty { LabeledContent("Card or account", value: source) }
                if let file = transaction.importFile, !file.isEmpty { LabeledContent("Import", value: file) }
            }
            if session.canEdit {
                Section {
                    if transaction.status == "active" {
                        Button("Delete Transaction", role: .destructive) { confirmsDelete = true }
                    } else {
                        Button("Restore Transaction") { save { try await session.restoreDeleted(transaction.id) } }
                    }
                }
            }
        }
        .disabled(saving || !session.canEdit)
        .navigationTitle("Transaction")
        .navigationBarTitleDisplayMode(.inline)
        .toolbar { if saving { ToolbarItem(placement: .topBarTrailing) { ProgressView() } } }
        .sheet(item: $picker) { kind in
            NavigationStack {
                switch kind {
                case .category:
                    TagPicker(title: "Category", selected: transaction.proposedTag.map { [$0] } ?? [],
                              noneLabel: "Uncategorized", includesUncategorized: false, allowsNew: true) { name in
                        save { try await session.setCategory(name, of: transaction.id) }
                    }
                case .tag:
                    TagPicker(title: "Add Tag", selected: Set(transaction.tags), noneLabel: nil,
                              includesUncategorized: false, allowsNew: true) { name in
                        guard let name, !transaction.tags.contains(name) else { return }
                        let tags = transaction.otherTags + [name]
                        save { try await session.setTags(tags, of: transaction.id) }
                    }
                }
            }
        }
        .confirmationDialog("Delete this transaction?", isPresented: $confirmsDelete, titleVisibility: .visible) {
            Button("Delete", role: .destructive) { save { try await session.delete(transaction.id) } }
        } message: {
            Text("It leaves your totals. You can restore it from the Deleted filter.")
        }
        .errorAlert($error)
    }

    private var typeBinding: Binding<String?> {
        Binding(get: { transaction.transactionType }, set: { type in
            guard type != transaction.transactionType else { return }
            save { try await session.setType(type, of: transaction) }
        })
    }

    /// Saves, then shows the row as the server now has it: changing a category
    /// can also change its type and tags.
    private func save(_ action: @escaping () async throws -> Void) {
        guard !saving else { return }
        saving = true
        Task {
            defer { saving = false }
            var failure: String?
            do { try await action() } catch { failure = error.userMessage }
            if let fresh = try? await session.transaction(transaction.id) { transaction = fresh }
            if failure == nil {
                session.dataChanged()
                onChange(transaction)
            }
            error = failure
        }
    }
}

/// Picks one category or tag, with subcategories under their parent.
struct TagPicker: View {
    @Environment(Session.self) private var session
    @Environment(\.dismiss) private var dismiss
    let title: String
    let selected: Set<String>
    /// Label of the "nothing" choice, or nil to leave it out.
    let noneLabel: String?
    let includesUncategorized: Bool
    let allowsNew: Bool
    let onPick: (String?) -> Void
    @State private var search = ""

    init(title: String, selected: Set<String>, noneLabel: String?, includesUncategorized: Bool, allowsNew: Bool,
         onPick: @escaping (String?) -> Void) {
        self.title = title
        self.selected = selected
        self.noneLabel = noneLabel
        self.includesUncategorized = includesUncategorized
        self.allowsNew = allowsNew
        self.onPick = onPick
    }

    var body: some View {
        List {
            if text.isEmpty {
                if let noneLabel { choice(noneLabel, value: nil, isSelected: selected.isEmpty) }
                if includesUncategorized {
                    choice(TagName.label(TagName.none), value: TagName.none, isSelected: selected.contains(TagName.none))
                }
                ForEach(TagTree.ordered(session.tags), id: \.tag.name) { entry in
                    choice(entry.tag.name, value: entry.tag.name, isSelected: selected.contains(entry.tag.name))
                        .padding(.leading, CGFloat(entry.depth) * 20)
                }
            } else {
                ForEach(matches) { tag in
                    choice(tag.name, value: tag.name, isSelected: selected.contains(tag.name))
                }
                if allowsNew, !session.tags.contains(where: { $0.name.lowercased() == text.lowercased() }) {
                    Button("Create “\(text)”", systemImage: "plus") { pick(text) }
                }
            }
        }
        .searchable(text: $search, placement: .navigationBarDrawer(displayMode: .always))
        .navigationTitle(title)
        .navigationBarTitleDisplayMode(.inline)
        .task { if session.tags.isEmpty { await session.refreshLookups() } }
    }

    private var text: String { search.trimmingCharacters(in: .whitespaces) }
    private var matches: [Tag] { session.tags.filter { $0.name.localizedCaseInsensitiveContains(text) } }

    private func choice(_ label: String, value: String?, isSelected: Bool) -> some View {
        Button { pick(value) } label: {
            HStack {
                Text(label).foregroundStyle(.primary)
                Spacer()
                if isSelected { Image(systemName: "checkmark").foregroundStyle(.tint) }
            }
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .accessibilityAddTraits(isSelected ? .isSelected : [])
    }

    private func pick(_ value: String?) {
        onPick(value)
        dismiss()
    }
}

enum TagTree {
    /// Parents in name order, each followed by its descendants.
    static func ordered(_ tags: [Tag]) -> [(tag: Tag, depth: Int)] {
        let names = Set(tags.map(\.name))
        let children = Dictionary(grouping: tags) { tag in tag.groupTag.flatMap { names.contains($0) ? $0 : nil } }
        var result: [(tag: Tag, depth: Int)] = []
        var visited: Set<String> = []
        func add(_ parent: String?, depth: Int) {
            for tag in (children[parent] ?? []).sorted(by: { $0.name.localizedStandardCompare($1.name) == .orderedAscending })
            where visited.insert(tag.name).inserted {
                result.append((tag, depth))
                add(tag.name, depth: depth + 1)
            }
        }
        add(nil, depth: 0)
        return result
    }
}
