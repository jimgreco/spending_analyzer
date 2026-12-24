import XCTest
@testable import Spending

final class PeriodTests: XCTestCase {
    private func day(_ text: String) -> Date { Day.date(text)! }
    private func days(_ span: DateSpan?) -> [String?] { [span?.from.map(Day.string), span?.to.map(Day.string)] }

    func testMonthInProgressComparesWithTheSameDays() {
        let today = day("2026-12-22"), period = Period.current(today: today)
        XCTAssertEqual(days(period.span(today: today)), ["2026-12-01", "2026-12-31"])
        XCTAssertEqual(days(period.comparisonSpan(today: today)), ["2026-11-01", "2026-11-22"])
    }

    func testShortPreviousMonthIsNotOverrun() {
        let today = day("2026-03-30")
        XCTAssertEqual(days(Period.current(today: today).comparisonSpan(today: today)), ["2026-02-01", "2026-02-28"])
    }

    func testFinishedMonthsCompareWhole() {
        let last = Period.previousMonth(today: day("2026-01-15"))
        XCTAssertEqual(last, .month(year: 2025, month: 12))
        XCTAssertEqual(days(last.comparisonSpan(today: day("2026-01-15"))), ["2025-11-01", "2025-11-30"])
        let today = day("2026-02-28")
        XCTAssertEqual(days(Period.current(today: today).comparisonSpan(today: today)), ["2026-01-01", "2026-01-31"])
    }

    func testLongerPeriods() {
        let today = day("2026-12-22")
        XCTAssertEqual(days(Period.last3Months.span(today: today)), ["2026-10-01", "2026-12-22"])
        XCTAssertEqual(days(Period.last3Months.comparisonSpan(today: today)), ["2026-07-10", "2026-09-30"])
        XCTAssertEqual(days(Period.yearToDate.comparisonSpan(today: today)), ["2025-01-01", "2025-12-22"])
        XCTAssertEqual(days(Period.last12Months.span(today: today)), ["2026-01-01", "2026-12-22"])
        XCTAssertNil(Period.all.comparisonSpan(today: today))
        XCTAssertTrue(Period.all.span(today: today).queryItems.isEmpty)
    }

    func testEveryMonthGetsABar() {
        let bars = MonthBar.fill(DateSpan(from: day("2025-11-01"), to: day("2026-02-28")), with: [.init(month: "2026-01", total: 5)])
        XCTAssertEqual(bars.map(\.key), ["2025-11", "2025-12", "2026-01", "2026-02"])
        XCTAssertEqual(bars.map(\.total), [0, 0, 5, 0])
    }
}

final class ModelTests: XCTestCase {
    /// A row exactly as the server sends it, extra fields included.
    func testDecodesAServerTransaction() throws {
        let json = """
        {"id": 7, "date": "2026-12-03", "description": "SYNTHETIC STORE", "amount": 12.5, "original_amount": null,
         "amount_revision": 0, "source": "Example Card", "import_file": "example.csv", "status": "active", "dedup_of": null,
         "correction_scope": null, "correction_note": null, "transaction_type": "expense", "type_source": "tag",
         "type_revision": 2, "type_updated_at": null, "needs_review": true, "suggested_tag": null,
         "categorization_reason": "Merchant is ambiguous", "categorization_confidence": "medium",
         "categorization_example_ids": [], "primary_tag": "Groceries", "primary_tag_implicit": ["Food"],
         "tags": ["Groceries", "Trip"], "type_sign_issue": null}
        """
        let row = try JSONDecoder().decode(Transaction.self, from: Data(json.utf8))
        XCTAssertEqual(row.proposedTag, "Groceries")
        XCTAssertEqual(row.otherTags, ["Trip"])
        XCTAssertEqual(row.typeRevision, 2)
    }

    func testCategoriesNestAndSurviveLoops() {
        func stats(_ links: [(String, String)]) -> Stats {
            Stats(total: 60, count: 6, byMonth: [], bySource: [],
                  byTag: [.init(tag: "Dining", total: 40, count: 4), .init(tag: "Coffee", total: 10, count: 2), .init(tag: "Gas", total: 15, count: 1)],
                  untagged: .init(total: 20, count: 1), tagHierarchy: links.map { .init(child: $0.0, parent: $0.1) })
        }
        let categories = stats([("Coffee", "Dining"), ("Gas", "Hidden parent")]).categories
        XCTAssertEqual(categories.map(\.name), ["Dining", TagName.none, "Gas"])
        XCTAssertEqual(categories[0].children.map(\.name), ["Coffee"])
        _ = stats([("Coffee", "Dining"), ("Dining", "Coffee")]).categories
    }

    func testTagTreeOrder() {
        let tags = [("Travel", nil), ("Coffee", "Dining"), ("Dining", nil), ("Orphan", "Gone")]
            .map { Tag(name: $0.0, groupTag: $0.1, transactionCount: nil) }
        XCTAssertEqual(TagTree.ordered(tags).map { "\($0.depth)\($0.tag.name)" }, ["0Dining", "1Coffee", "0Orphan", "0Travel"])
    }

    func testFilterQuery() {
        let filter = TransactionFilter(search: " joe's ", period: .month(year: 2026, month: 11), tag: "Food & Drink", source: "Card")
        let items = Dictionary(uniqueKeysWithValues: filter.queryItems().map { ($0.name, $0.value) })
        XCTAssertEqual(items, ["status": "active", "date_from": "2026-11-01", "date_to": "2026-11-30",
                               "search": "joe's", "tag": "Food & Drink", "source": "Card"])
        XCTAssertEqual(filter.activeCount, 3)
    }

    func testMultipartBodyKeepsBytesAndEscapesNames() {
        let file = StatementFile(name: "a\"b\r\nX: y.csv", data: Data([0, 255, 10]))
        let body = StatementFile.multipartBody([file], boundary: "B")
        XCTAssertNotNil(body.range(of: Data([0, 255, 10])))
        let head = String(decoding: body.prefix(120), as: UTF8.self)
        XCTAssertTrue(head.contains("filename=\"a%22b"))
        XCTAssertFalse(head.contains("\nX: y"))
    }

    func testTimestamps() {
        XCTAssertNotNil(ImportView.timestamp("2026-12-23T04:25:05.123456+00:00"))
        XCTAssertNotNil(ImportView.timestamp("2026-12-23T04:25:05+00:00"))
    }
}

@MainActor
final class SessionTests: XCTestCase {
    private func session(replying status: Int, _ json: String) -> Session {
        Session(transport: { request in
            (Data(json.utf8), HTTPURLResponse(url: request.url!, statusCode: status, httpVersion: nil, headerFields: nil)!)
        }, token: "demo")
    }

    func testRefusedTokenSignsOut() async {
        let session = session(replying: 401, #"{"detail": "Invalid or expired session"}"#)
        await session.restore()
        XCTAssertEqual(session.phase, .signedOut)
    }

    func testServerMessageReachesTheUser() async {
        let session = session(replying: 409, #"{"detail": "Reload before saving"}"#)
        do {
            try await session.delete(1)
            XCTFail("Expected an error")
        } catch {
            XCTAssertEqual(error.userMessage, "Reload before saving")
        }
    }

    func testPKCEMatchesTheServer() {
        // RFC 7636, appendix B.
        XCTAssertEqual(Session.challenge(for: "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"), "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM")
        XCTAssertEqual(Session.randomVerifier().count, 43)
        XCTAssertNotEqual(Session.randomVerifier(), Session.randomVerifier())
    }

    func testCallback() throws {
        XCTAssertEqual(try Session.code(from: URL(string: "com.jimgreco.spending://signin?code=a.b-c")!), "a.b-c")
        XCTAssertThrowsError(try Session.code(from: URL(string: "com.jimgreco.spending://signin?error=denied")!))
    }

    func testDemoCoversTheMainJourneys() async throws {
        let server = DemoServer()
        let session = Session(transport: { try await server.respond(to: $0) }, token: "demo")
        await session.restore()
        XCTAssertTrue(session.canEdit)

        let review = TransactionFilter(status: "review")
        let before = try await session.transactions(review, page: 1)
        let first = try XCTUnwrap(before.transactions.first)
        try await session.review(first.id, category: "Brand new", tags: ["Trip"])
        let after = try await session.transactions(review, page: 1)
        XCTAssertEqual(after.total, before.total - 1)
        let saved = try await session.transaction(first.id)
        XCTAssertEqual(saved.primaryTag, "Brand new")

        try await session.setType("transfer", of: saved)
        try await session.delete(first.id)
        let deleted = try await session.transactions(TransactionFilter(status: "deleted"), page: 1)
        XCTAssertEqual(deleted.transactions.map(\.id), [first.id])

        let stats = try await session.stats(DateSpan())
        XCTAssertEqual(stats.byMonth.reduce(0) { $0 + $1.total }, stats.total, accuracy: 0.01)
    }

    func testRemovingRowsNeverSkipsAPage() async throws {
        let server = DemoServer()
        let session = Session(transport: { try await server.respond(to: $0) }, token: "demo")
        await session.restore()
        let list = TransactionList(), filter = TransactionFilter()
        await list.reload(filter, session: session)
        let total = list.total
        for row in list.rows.prefix(10) {
            try await session.delete(row.id)
            list.remove(row.id)
        }
        while list.hasMore, list.error == nil { await list.loadMore(filter, session: session) }
        XCTAssertEqual(list.rows.count, total - 10)
        XCTAssertEqual(Set(list.rows.map(\.id)).count, list.rows.count)
    }
}

@MainActor
final class AppLockTests: XCTestCase {
    private func makeLock(_ outcome: AppLock.Outcome, onPrompt: @escaping () -> Void = {}) -> AppLock {
        AppLock(isEnabled: true) { onPrompt(); return outcome }
    }

    func testStartsLockedAndLocksAgain() async {
        let lock = makeLock(.unlocked)
        XCTAssertTrue(lock.isLocked)
        await lock.unlock()
        XCTAssertFalse(lock.isLocked)
        lock.lock()
        XCTAssertTrue(lock.isLocked)
    }

    func testCancellingStaysLockedAndPromptsOnlyOncePerLock() async {
        var prompts = 0
        let lock = makeLock(.cancelled) { prompts += 1 }
        await lock.unlockAutomaticallyIfNeeded()
        await lock.unlockAutomaticallyIfNeeded()
        XCTAssertTrue(lock.isLocked)
        XCTAssertEqual(prompts, 1)
        lock.lock()
        await lock.unlockAutomaticallyIfNeeded()
        XCTAssertEqual(prompts, 2)
    }

    func testAFailureStaysLockedAndSaysWhy() async {
        let lock = makeLock(.unavailable("Face ID is locked."))
        await lock.unlock()
        XCTAssertTrue(lock.isLocked)
        XCTAssertEqual(lock.message, "Face ID is locked.")
    }

    func testWithoutAPasscodeThereIsNothingToCheck() async {
        let lock = makeLock(.noPasscode)
        await lock.unlock()
        XCTAssertFalse(lock.isLocked)
    }

    func testDemoIsNeverLocked() {
        let lock = AppLock(isEnabled: false) { .cancelled }
        lock.lock()
        XCTAssertFalse(lock.isLocked)
    }
}
