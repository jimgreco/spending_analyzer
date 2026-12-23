import Foundation

struct User: Codable, Equatable {
    let email: String
    let name: String?
    let role: String

    var canEdit: Bool { role != "read" }
}

struct Transaction: Codable, Identifiable, Hashable {
    let id: Int
    var date: String
    var description: String
    /// Charges are positive, credits negative, as in the web app.
    var amount: Double
    var source: String?
    var importFile: String?
    var status: String
    var transactionType: String?
    var typeSource: String?
    var typeRevision: Int
    var needsReview: Bool
    var suggestedTag: String?
    var categorizationReason: String?
    var primaryTag: String?
    var tags: [String]

    enum CodingKeys: String, CodingKey {
        case id, date, description, amount, source, status, tags
        case importFile = "import_file"
        case transactionType = "transaction_type"
        case typeSource = "type_source"
        case typeRevision = "type_revision"
        case needsReview = "needs_review"
        case suggestedTag = "suggested_tag"
        case categorizationReason = "categorization_reason"
        case primaryTag = "primary_tag"
    }

    /// The category a review item proposes. Older items carry it as a suggestion.
    var proposedTag: String? { primaryTag ?? suggestedTag }
    /// Tags other than the category.
    var otherTags: [String] { tags.filter { $0 != primaryTag } }
}

struct TransactionPage: Codable {
    let transactions: [Transaction]
    let total: Int
    let page: Int
    let pages: Int
}

enum TransactionType: String, CaseIterable, Identifiable {
    case expense, refund, income, transfer

    var id: String { rawValue }
    var label: String { rawValue.capitalized }
}

struct Stats: Codable, Equatable {
    struct Month: Codable, Equatable { let month: String; let total: Double }
    struct Source: Codable, Equatable { let source: String?; let total: Double; let count: Int }
    struct TagTotal: Codable, Equatable { let tag: String; let total: Double; let count: Int }
    struct Untagged: Codable, Equatable { let total: Double; let count: Int }
    struct Link: Codable, Equatable {
        let child: String
        let parent: String
        enum CodingKeys: String, CodingKey { case child = "child_tag", parent = "parent_tag" }
    }

    let total: Double
    let count: Int
    let byMonth: [Month]
    let bySource: [Source]
    let byTag: [TagTotal]
    let untagged: Untagged
    let tagHierarchy: [Link]

    enum CodingKeys: String, CodingKey {
        case total, count, untagged
        case byMonth = "by_month"
        case bySource = "by_source"
        case byTag = "by_tag"
        case tagHierarchy = "tag_hierarchy"
    }

    /// One line of the category breakdown. A parent's total already includes its children.
    struct Category: Identifiable, Equatable {
        let name: String
        let total: Double
        let count: Int
        let children: [Category]
        var id: String { name }
    }

    var categories: [Category] {
        let parents = Dictionary(tagHierarchy.map { ($0.child, $0.parent) }) { first, _ in first }
        let present = Set(byTag.map(\.tag))
        func build(_ row: TagTotal, seen: Set<String>) -> Category {
            let seen = seen.union([row.tag])
            let children = byTag
                .filter { parents[$0.tag] == row.tag && !seen.contains($0.tag) }
                .map { build($0, seen: seen) }
            return Category(name: row.tag, total: row.total, count: row.count,
                            children: children.sorted { $0.total > $1.total })
        }
        var roots = byTag
            .filter { row in parents[row.tag].map { !present.contains($0) } ?? true }
            .map { build($0, seen: []) }
        if untagged.count > 0 {
            roots.append(Category(name: TagName.none, total: untagged.total, count: untagged.count, children: []))
        }
        return roots.sorted { $0.total > $1.total }
    }
}

enum TagName {
    /// The server's filter value for "no category or tags".
    static let none = "__none__"

    static func label(_ name: String) -> String { name == none ? "Uncategorized" : name }
}

struct Tag: Codable, Identifiable, Hashable {
    let name: String
    let groupTag: String?
    let transactionCount: Int?
    var id: String { name }

    enum CodingKeys: String, CodingKey {
        case name
        case groupTag = "group_tag"
        case transactionCount = "tx_count"
    }
}

struct TagList: Codable { let tags: [Tag] }

struct UploadsInfo: Codable {
    let allSources: [String]
    enum CodingKeys: String, CodingKey { case allSources = "all_sources" }
}

struct UploadJob: Codable, Identifiable, Equatable {
    struct Result: Codable, Equatable {
        let message: String?
        let new: Int?
        let dupes: Int?
    }

    let jobId: String
    let filename: String
    let status: String
    let result: Result?
    let createdAt: String

    var id: String { jobId }
    var isRunning: Bool { !["done", "error", "interrupted"].contains(status) }
    var failed: Bool { ["error", "interrupted"].contains(status) }

    enum CodingKeys: String, CodingKey {
        case filename, status, result
        case jobId = "job_id"
        case createdAt = "created_at"
    }

    var summary: String {
        if isRunning {
            return switch status {
            case "parsing": "Reading the statement…"
            case "categorizing": "Choosing categories…"
            case "saving": "Saving…"
            default: "Waiting…"
            }
        }
        if failed { return result?.message ?? "Import failed. Try the file again." }
        let new = result?.new ?? 0, dupes = result?.dupes ?? 0
        if new == 0, dupes == 0, let message = result?.message { return message }
        return "\(new) new" + (dupes > 0 ? " · \(dupes) already there" : "")
    }
}

struct UploadJobs: Codable { let jobs: [UploadJob] }

struct BankStatus: Codable {
    struct Item: Codable, Identifiable {
        struct Account: Codable, Identifiable {
            let id: Int
            let name: String?
            let mask: String?
            let enabled: Bool
        }
        struct Outcome: Codable {
            let message: String?
            let new: Int?
        }

        let id: Int
        let institutionName: String?
        let status: String
        let lastSyncedAt: String?
        let lastResult: Outcome?
        let syncing: Bool
        let accounts: [Account]

        enum CodingKeys: String, CodingKey {
            case id, status, syncing, accounts
            case institutionName = "institution_name"
            case lastSyncedAt = "last_synced_at"
            case lastResult = "last_result"
        }
    }

    let enabled: Bool
    let items: [Item]
}

/// What a transaction list shows. Maps one-to-one to `/api/transactions` parameters.
struct TransactionFilter: Hashable {
    var search = ""
    var period: Period = .all
    var tag: String?
    var source: String?
    var type: String?
    var status = "active"

    /// How many choices differ from "everything", not counting the search text.
    var activeCount: Int {
        [period != .all, tag != nil, source != nil, type != nil, status != "active"].filter { $0 }.count
    }

    func queryItems(today: Date = .now) -> [URLQueryItem] {
        var items = [URLQueryItem(name: "status", value: status)] + period.span(today: today).queryItems
        let text = search.trimmingCharacters(in: .whitespaces)
        if !text.isEmpty { items.append(URLQueryItem(name: "search", value: text)) }
        if let tag { items.append(URLQueryItem(name: "tag", value: tag)) }
        if let source { items.append(URLQueryItem(name: "source", value: source)) }
        if let type { items.append(URLQueryItem(name: "transaction_type", value: type)) }
        return items
    }
}
