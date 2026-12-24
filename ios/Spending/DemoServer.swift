#if DEBUG
import Foundation

/// A stand-in for the website when a debug build is launched with `-demo`: made-up
/// transactions kept in memory, so every screen can be tried without signing in.
@MainActor
final class DemoServer {
    private var transactions: [Transaction] = []
    private var tags: [Tag]
    private var jobs: [UploadJob] = []
    private static let cards = ["Amex Gold", "Chase Sapphire", "Citi Double Cash"]
    private static let excluded = "Transfers"

    init(today: Date = .now) {
        let parents = ["Coffee": "Dining", "Restaurants": "Dining", "Flights": "Travel", "Hotels": "Travel"]
        tags = ["Coffee", "Dining", "Flights", "Groceries", "Health", "Hotels", "Restaurants", "Shopping",
                "Subscriptions", "Transfers", "Transport", "Travel", "Utilities"]
            .map { Tag(name: $0, groupTag: parents[$0], transactionCount: nil) }

        let merchants: [(name: String, tag: String, low: Double, high: Double, perMonth: Int)] = [
            ("BLUE BOTTLE COFFEE", "Coffee", 5, 18, 6), ("SWEETGREEN MIDTOWN", "Restaurants", 14, 32, 4),
            ("CARBONE NEW YORK", "Restaurants", 120, 400, 1), ("WHOLE FOODS MARKET", "Groceries", 35, 190, 4),
            ("TRADER JOE'S #558", "Groceries", 25, 120, 3), ("DELTA AIR LINES", "Flights", 180, 900, 1),
            ("MARRIOTT BONVOY", "Hotels", 220, 700, 1), ("AMAZON MKTPLACE PMTS", "Shopping", 12, 220, 4),
            ("NETFLIX.COM", "Subscriptions", 15.49, 15.49, 1), ("CON EDISON", "Utilities", 90, 210, 1),
            ("UBER *TRIP", "Transport", 11, 58, 4), ("CVS/PHARMACY", "Health", 8, 60, 1),
            ("ZELLE TRANSFER TO SAVINGS", "Transfers", 800, 2200, 1)
        ]
        var seed: UInt64 = 42
        func random() -> Double {
            seed = seed &* 6_364_136_223_846_793_005 &+ 1_442_695_040_888_963_407
            return Double(seed >> 33) / Double(UInt64(1) << 31)
        }
        var id = 1
        for offset in 0..<14 {
            let start = Day.adding(months: -offset, to: Day.monthStart(today))
            for merchant in merchants {
                for _ in 0..<merchant.perMonth {
                    let day = Day.adding(days: Int(random() * 28), to: start)
                    let amount = ((merchant.low + random() * (merchant.high - merchant.low)) * 100).rounded() / 100
                    let card = Self.cards[Int(random() * 3)]
                    let isRefund = merchant.tag == "Shopping" && random() > 0.85
                    let unsure = offset < 2 && random() > 0.72
                    guard day <= today else { continue }
                    transactions.append(Transaction(
                        id: id, date: Day.string(day), description: merchant.name, amount: isRefund ? -amount : amount,
                        source: card, importFile: "\(card) \(Day.monthKey(start))", status: "active",
                        transactionType: merchant.tag == Self.excluded ? "transfer" : isRefund ? "refund" : "expense",
                        typeSource: "tag", typeRevision: 0, needsReview: unsure, suggestedTag: nil,
                        categorizationReason: unsure ? "You've filed this merchant two different ways." : nil,
                        primaryTag: merchant.tag, tags: []))
                    id += 1
                }
            }
        }
        transactions.sort { ($0.date, $0.id) > ($1.date, $1.id) }
        jobs = [UploadJob(jobId: "demo-1", filename: "Amex Gold statement.pdf", status: "done",
                          result: .init(message: nil, new: 38, dupes: 2), createdAt: "")]
    }

    func respond(to request: URLRequest) async throws -> (Data, URLResponse) {
        try await Task.sleep(for: .milliseconds(150))
        let (status, body) = try route(request)
        return (body, HTTPURLResponse(url: request.url!, statusCode: status, httpVersion: nil, headerFields: nil)!)
    }

    private func route(_ request: URLRequest) throws -> (Int, Data) {
        let components = URLComponents(url: request.url!, resolvingAgainstBaseURL: false)!
        let path = components.path.split(separator: "/").map(String.init)
        let query = Dictionary((components.queryItems ?? []).map { ($0.name, $0.value ?? "") }) { first, _ in first }
        let body = request.httpBody.flatMap { try? JSONSerialization.jsonObject(with: $0) as? [String: Any] } ?? [:]
        func json(_ value: some Encodable) throws -> (Int, Data) { (200, try JSONEncoder().encode(value)) }
        let done = (200, Data("{}".utf8))

        switch (request.httpMethod ?? "GET", path.joined(separator: "/")) {
        case ("GET", "auth/me"): return try json(User(email: "demo@example.com", name: "Demo", role: "owner"))
        case ("GET", "api/stats"): return try json(stats(query))
        case ("GET", "api/transactions"): return try json(page(query))
        case ("GET", "api/tags"): return try json(TagList(tags: tags))
        case ("GET", "api/uploads"): return try json(UploadsInfo(allSources: Self.cards))
        case ("GET", "api/upload/jobs"): return try json(UploadJobs(jobs: jobs))
        case ("GET", "api/plaid/status"):
            return try json(BankStatus(enabled: true, items: [.init(
                id: 1, institutionName: "Chase", status: "ok",
                lastSyncedAt: ISO8601DateFormatter().string(from: .now.addingTimeInterval(-7200)),
                lastResult: .init(message: nil, new: 4), syncing: false, accounts: [])]))
        case ("POST", "api/upload"):
            jobs.insert(UploadJob(jobId: UUID().uuidString, filename: "Statement.pdf", status: "done",
                                  result: .init(message: nil, new: 0, dupes: 12), createdAt: ""), at: 0)
            return done
        case ("POST", "api/review/accept"):
            let ids = body["ids"] as? [Int] ?? []
            for index in transactions.indices where ids.contains(transactions[index].id) { transactions[index].needsReview = false }
            return done
        default: break
        }

        guard path.count >= 3, path[0] == "api", path[1] == "transactions", let id = Int(path[2]),
              let index = transactions.firstIndex(where: { $0.id == id }) else { return done }
        switch (request.httpMethod ?? "GET", path.count > 3 ? path[3] : "") {
        case ("GET", ""): return try json(transactions[index])
        case ("DELETE", ""): transactions[index].status = "deleted"
        case (_, "restore"): transactions[index].status = "active"
        case (_, "primary-tag"):
            let old = transactions[index].primaryTag, new = body["primary_tag"] as? String
            transactions[index].tags.removeAll { $0 == new }
            if let old, old != new { transactions[index].tags.append(old) }
            transactions[index].primaryTag = new
            transactions[index].needsReview = false
            create(new)
        case (_, "tags"):
            transactions[index].tags = body["tags"] as? [String] ?? []
            transactions[index].tags.forEach(create)
        case (_, "review"):
            transactions[index].primaryTag = body["primary_tag"] as? String
            transactions[index].tags = body["tags"] as? [String] ?? []
            transactions[index].needsReview = false
            create(transactions[index].primaryTag)
        case (_, "type"):
            transactions[index].transactionType = body["transaction_type"] as? String
            transactions[index].typeSource = "manual"
            transactions[index].typeRevision += 1
        default: break
        }
        return done
    }

    private func create(_ name: String?) {
        guard let name, !tags.contains(where: { $0.name == name }) else { return }
        tags.append(Tag(name: name, groupTag: nil, transactionCount: nil))
    }

    private func matches(_ row: Transaction, _ query: [String: String]) -> Bool {
        if let from = query["date_from"], row.date < from { return false }
        if let to = query["date_to"], row.date > to { return false }
        if let source = query["source"], row.source != source { return false }
        if let text = query["search"], !row.description.localizedCaseInsensitiveContains(text) { return false }
        if let type = query["transaction_type"], (row.transactionType ?? "unreviewed") != type { return false }
        if let tag = query["tag"] {
            if tag == TagName.none { return row.primaryTag == nil && row.tags.isEmpty }
            return ancestry(row.primaryTag).contains(tag) || row.tags.contains(tag)
        }
        return true
    }

    private func ancestry(_ name: String?) -> [String] {
        guard let name else { return [] }
        return [name] + ancestry(tags.first { $0.name == name }?.groupTag)
    }

    private func page(_ query: [String: String]) -> TransactionPage {
        let status = query["status"] ?? "active"
        let rows = transactions.filter {
            (status == "review" ? $0.status == "active" && $0.needsReview : $0.status == status) && matches($0, query)
        }
        let size = Int(query["per_page"] ?? "") ?? 100, page = Int(query["page"] ?? "") ?? 1
        return TransactionPage(transactions: Array(rows.dropFirst((page - 1) * size).prefix(size)), total: rows.count,
                               page: page, pages: max(1, (rows.count + size - 1) / size))
    }

    private func stats(_ query: [String: String]) -> Stats {
        let rows = transactions.filter { $0.status == "active" && $0.primaryTag != Self.excluded && matches($0, query) }
        func sum(_ rows: [Transaction]) -> Double { rows.reduce(0) { $0 + $1.amount } }
        var byTag: [String: [Transaction]] = [:]
        for row in rows { for name in ancestry(row.primaryTag) { byTag[name, default: []].append(row) } }
        let untagged = rows.filter { $0.primaryTag == nil }
        return Stats(
            total: sum(rows), count: rows.count,
            byMonth: Dictionary(grouping: rows) { String($0.date.prefix(7)) }
                .map { Stats.Month(month: $0.key, total: sum($0.value)) }.sorted { $0.month < $1.month },
            bySource: Dictionary(grouping: rows) { $0.source ?? "" }
                .map { Stats.Source(source: $0.key, total: sum($0.value), count: $0.value.count) }.sorted { $0.total > $1.total },
            byTag: byTag.map { Stats.TagTotal(tag: $0.key, total: sum($0.value), count: $0.value.count) }.sorted { $0.total > $1.total },
            untagged: .init(total: sum(untagged), count: untagged.count),
            tagHierarchy: tags.compactMap { tag in tag.groupTag.map { Stats.Link(child: tag.name, parent: $0) } })
    }
}
#endif
