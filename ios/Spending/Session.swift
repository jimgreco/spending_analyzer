import AuthenticationServices
import CryptoKit
import Foundation
import Observation
import UIKit

enum APIError: LocalizedError, Equatable {
    case signedOut
    case offline
    case message(String)
    case server(Int, String?)

    var errorDescription: String? {
        switch self {
        case .signedOut: "Your sign-in expired. Sign in again."
        case .offline: "Couldn't reach Spending. Check your connection and try again."
        case .message(let message): message
        case .server(let status, let message): message ?? "Spending returned an error (\(status))."
        }
    }
}

/// Google sign-in through the website, and every call to its API.
@MainActor
@Observable
final class Session {
    enum Phase: Equatable {
        case restoring
        case signedOut
        case signedIn(User)
    }

    enum AppTab: Hashable { case overview, transactions, review, add }

    typealias Transport = (URLRequest) async throws -> (Data, URLResponse)

    private(set) var phase: Phase = .restoring
    private(set) var reviewCount = 0
    private(set) var tags: [Tag] = []
    private(set) var sources: [String] = []
    /// Goes up whenever transactions change, so other screens know to reload.
    private(set) var dataVersion = 0
    var tab: AppTab = .overview
    /// Statements opened from another app, waiting for the user to confirm.
    var incomingFiles: [StatementFile] = []

    var user: User? {
        if case .signedIn(let user) = phase { user } else { nil }
    }
    var canEdit: Bool { user?.canEdit ?? false }

    let baseURL: URL
    private let transport: Transport
    private var token: String?
    private var authentication: WebSignIn?

    private static let tokenKey = "app-token"
    private static let userKey = "user"
    private static let renewedKey = "token-renewed-at"

    init(baseURL: URL = Session.configuredBaseURL, transport: Transport? = nil, token: String? = nil) {
        self.baseURL = baseURL
        self.token = token
        #if DEBUG
        if transport == nil, ProcessInfo.processInfo.arguments.contains("-demo") {
            let server = DemoServer()
            self.transport = { try await server.respond(to: $0) }
            self.token = "demo"
            let tabs: [String: AppTab] = ["overview": .overview, "transactions": .transactions, "review": .review, "import": .add]
            tab = UserDefaults.standard.string(forKey: "tab").flatMap { tabs[$0] } ?? .overview
            return
        }
        #endif
        self.transport = transport ?? { try await URLSession.shared.data(for: $0) }
    }

    nonisolated static var configuredBaseURL: URL {
        let value = Bundle.main.object(forInfoDictionaryKey: "API_BASE_URL") as? String ?? ""
        return URL(string: value).flatMap { $0.host() == nil ? nil : $0 } ?? URL(string: "https://spending-analyzer.jim-greco.com")!
    }

    // MARK: Sign in

    func restore() async {
        guard phase == .restoring else { return }
        token = token ?? Keychain.read(Self.tokenKey)
        guard token != nil else { phase = .signedOut; return }
        do {
            try await loadUser()
            await renewIfDue()
        } catch APIError.signedOut {
            return
        } catch {
            // Offline or a server hiccup is not a sign-out: open as the last known user.
            if let data = UserDefaults.standard.data(forKey: Self.userKey),
               let user = try? JSONDecoder().decode(User.self, from: data) {
                phase = .signedIn(user)
            } else {
                phase = .signedOut
            }
        }
    }

    /// Returns quietly if the user closes the sign-in sheet.
    func signIn() async throws {
        let verifier = Self.randomVerifier()
        var components = URLComponents(url: baseURL.appending(path: "auth/login"), resolvingAgainstBaseURL: false)!
        components.queryItems = [URLQueryItem(name: "app_challenge", value: Self.challenge(for: verifier))]
        let flow = WebSignIn()
        authentication = flow
        defer { authentication = nil }
        guard let callback = try await flow.start(url: components.url!) else { return }
        let code = try Self.code(from: callback)
        let response: TokenResponse = try await send("POST", "auth/app/token", body: ["code": code, "verifier": verifier], authorized: false)
        store(response.token)
        try await loadUser()
    }

    func signOut() {
        token = nil
        Keychain.delete(Self.tokenKey)
        UserDefaults.standard.removeObject(forKey: Self.userKey)
        UserDefaults.standard.removeObject(forKey: Self.renewedKey)
        reviewCount = 0
        tags = []
        sources = []
        incomingFiles = []
        tab = .overview
        phase = .signedOut
    }

    nonisolated static func code(from callback: URL) throws -> String {
        let items = URLComponents(url: callback, resolvingAgainstBaseURL: false)?.queryItems ?? []
        if let code = items.first(where: { $0.name == "code" })?.value, !code.isEmpty { return code }
        switch items.first(where: { $0.name == "error" })?.value {
        case "expired": throw APIError.message("That sign-in took too long. Try again.")
        case "denied": throw APIError.message("Google sign-in was declined.")
        default: throw APIError.message("Google sign-in didn't finish. Try again.")
        }
    }

    nonisolated static func challenge(for verifier: String) -> String {
        Data(SHA256.hash(data: Data(verifier.utf8))).base64URL
    }

    nonisolated static func randomVerifier() -> String {
        SymmetricKey(size: .bits256).withUnsafeBytes { Data($0) }.base64URL
    }

    private func store(_ newToken: String) {
        token = newToken
        Keychain.write(newToken, key: Self.tokenKey)
        UserDefaults.standard.set(Date.now, forKey: Self.renewedKey)
    }

    private func loadUser() async throws {
        let user: User = try await get("auth/me")
        if let data = try? JSONEncoder().encode(user) { UserDefaults.standard.set(data, forKey: Self.userKey) }
        phase = .signedIn(user)
    }

    /// Trades the token for a fresh one at most daily, so regular use never signs out.
    private func renewIfDue() async {
        let last = UserDefaults.standard.object(forKey: Self.renewedKey) as? Date ?? .distantPast
        guard token != "demo", Date.now.timeIntervalSince(last) > 24 * 3600 else { return }
        if let fresh: TokenResponse = try? await send("POST", "auth/app/renew"), token != nil { store(fresh.token) }
    }

    // MARK: Shared data

    /// The lists behind filters and pickers, and the Review badge.
    func refreshLookups() async {
        async let tagList: TagList? = try? get("api/tags")
        async let uploads: UploadsInfo? = try? get("api/uploads", [URLQueryItem(name: "limit", value: "1")])
        async let review: Void = refreshReviewCount()
        if let list = await tagList { tags = list.tags }
        if let info = await uploads { sources = info.allSources }
        await review
    }

    func refreshReviewCount() async {
        let items = [URLQueryItem(name: "status", value: "review"), URLQueryItem(name: "per_page", value: "1")]
        if let page: TransactionPage = try? await get("api/transactions", items) { reviewCount = page.total }
    }

    /// Call after any change to transactions. Returns the new version, so the
    /// screen that made the change can skip reloading itself.
    @discardableResult
    func dataChanged() -> Int {
        dataVersion += 1
        Task { await refreshLookups() }
        return dataVersion
    }

    // MARK: Transactions

    func stats(_ span: DateSpan) async throws -> Stats { try await get("api/stats", span.queryItems) }

    func transactions(_ filter: TransactionFilter, page: Int) async throws -> TransactionPage {
        try await get("api/transactions", filter.queryItems() + [
            URLQueryItem(name: "page", value: String(page)), URLQueryItem(name: "per_page", value: String(TransactionList.pageSize))
        ])
    }

    func transaction(_ id: Int) async throws -> Transaction { try await get("api/transactions/\(id)") }

    func setCategory(_ name: String?, of id: Int) async throws {
        try await change("PUT", "api/transactions/\(id)/primary-tag", body: ["primary_tag": name])
    }

    func setTags(_ names: [String], of id: Int) async throws {
        try await change("PUT", "api/transactions/\(id)/tags", body: ["tags": names])
    }

    func setType(_ type: String?, of transaction: Transaction) async throws {
        try await change("PUT", "api/transactions/\(transaction.id)/type",
                         body: TypeChange(transactionType: type, expectedRevision: transaction.typeRevision))
    }

    func delete(_ id: Int) async throws { try await change("DELETE", "api/transactions/\(id)", body: Nothing?.none) }
    func restoreDeleted(_ id: Int) async throws {
        try await change("POST", "api/transactions/\(id)/restore", body: Nothing?.none)
    }

    /// Settles a review item: this category and these tags are final.
    func review(_ id: Int, category: String?, tags: [String]) async throws {
        try await change("POST", "api/transactions/\(id)/review", body: ReviewDecision(primaryTag: category, tags: tags))
    }

    func acceptReviews(_ ids: [Int]) async throws {
        try await change("POST", "api/review/accept", body: ["ids": ids])
    }

    // MARK: Imports and banks

    func uploadJobs() async throws -> [UploadJob] {
        let jobs: UploadJobs = try await get("api/upload/jobs", [URLQueryItem(name: "limit", value: "20")])
        return jobs.jobs
    }

    func upload(_ files: [StatementFile]) async throws {
        let boundary = "spending-\(UUID().uuidString)"
        var request = try makeRequest("POST", "api/upload", authorized: true)
        request.timeoutInterval = 120
        request.setValue("multipart/form-data; boundary=\(boundary)", forHTTPHeaderField: "Content-Type")
        request.httpBody = StatementFile.multipartBody(files, boundary: boundary)
        let _: Nothing = try await perform(request)
    }

    func banks() async throws -> BankStatus { try await get("api/plaid/status") }
    func syncBank(_ id: Int) async throws {
        try await change("POST", "api/plaid/items/\(id)/sync", body: Nothing?.none)
    }

    // MARK: Requests

    private func get<T: Decodable>(_ path: String, _ query: [URLQueryItem] = []) async throws -> T {
        try await perform(makeRequest("GET", path, query: query, authorized: true))
    }

    private func send<T: Decodable>(_ method: String, _ path: String, body: (some Encodable)? = Nothing?.none,
                                    authorized: Bool = true) async throws -> T {
        var request = try makeRequest(method, path, authorized: authorized)
        if let body {
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
            request.httpBody = try JSONEncoder().encode(body)
        }
        return try await perform(request)
    }

    private func change(_ method: String, _ path: String, body: (some Encodable)?) async throws {
        let _: Nothing = try await send(method, path, body: body)
    }

    private func makeRequest(_ method: String, _ path: String, query: [URLQueryItem] = [], authorized: Bool) throws -> URLRequest {
        var components = URLComponents(url: baseURL.appending(path: path), resolvingAgainstBaseURL: false)!
        if !query.isEmpty {
            components.queryItems = query
            // URLComponents leaves "+" alone, but the server reads it as a space.
            components.percentEncodedQuery = components.percentEncodedQuery?.replacingOccurrences(of: "+", with: "%2B")
        }
        var request = URLRequest(url: components.url!, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 30)
        request.httpMethod = method
        request.httpShouldHandleCookies = false
        if authorized {
            guard let token else { throw APIError.signedOut }
            request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        }
        return request
    }

    private func perform<T: Decodable>(_ request: URLRequest) async throws -> T {
        let data: Data, response: URLResponse
        do {
            (data, response) = try await transport(request)
        } catch {
            if Task.isCancelled || (error as? URLError)?.code == .cancelled { throw CancellationError() }
            throw APIError.offline
        }
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else {
            let message = (try? JSONDecoder().decode(ServerError.self, from: data))?.detail
            let sentToken = request.value(forHTTPHeaderField: "Authorization")
            if status == 401, let sentToken {
                // Ignore a late refusal of a token that has since been replaced.
                if token.map({ "Bearer \($0)" }) == sentToken { signOut() }
                throw APIError.signedOut
            }
            throw APIError.server(status, message)
        }
        if T.self == Nothing.self { return Nothing() as! T }
        do {
            return try JSONDecoder().decode(T.self, from: data)
        } catch {
            throw APIError.server(status, "Spending sent something this version of the app can't read.")
        }
    }
}

struct Nothing: Codable {}
private struct TokenResponse: Decodable { let token: String }
/// FastAPI errors: `detail` is a string, or a list for malformed input.
private struct ServerError: Decodable { let detail: String }

private struct TypeChange: Encodable {
    let transactionType: String?
    let expectedRevision: Int

    enum CodingKeys: String, CodingKey {
        case transactionType = "transaction_type"
        case expectedRevision = "expected_revision"
    }

    // The server requires the key, so a cleared type is sent as null.
    func encode(to encoder: Encoder) throws {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encode(transactionType, forKey: .transactionType)
        try container.encode(expectedRevision, forKey: .expectedRevision)
    }
}

private struct ReviewDecision: Encodable {
    let primaryTag: String?
    let tags: [String]
    enum CodingKeys: String, CodingKey { case tags, primaryTag = "primary_tag" }
}

private extension Data {
    var base64URL: String {
        base64EncodedString()
            .replacingOccurrences(of: "+", with: "-")
            .replacingOccurrences(of: "/", with: "_")
            .replacingOccurrences(of: "=", with: "")
    }
}

/// The system sign-in sheet, which shares Safari's Google session.
@MainActor
private final class WebSignIn: NSObject, ASWebAuthenticationPresentationContextProviding {
    private var session: ASWebAuthenticationSession?

    /// The callback URL, or nil if the user closed the sheet.
    func start(url: URL) async throws -> URL? {
        try await withCheckedThrowingContinuation { continuation in
            var finished = false
            let finish: (URL?, Error?) -> Void = { callback, error in
                guard !finished else { return }
                finished = true
                if let callback {
                    continuation.resume(returning: callback)
                } else if (error as? ASWebAuthenticationSessionError)?.code == .canceledLogin {
                    continuation.resume(returning: nil)
                } else {
                    continuation.resume(throwing: APIError.message("Google sign-in couldn't open. Try again."))
                }
            }
            let session = ASWebAuthenticationSession(url: url, callback: .customScheme("com.jimgreco.spending"),
                                                     completionHandler: finish)
            session.presentationContextProvider = self
            self.session = session
            if !session.start() { finish(nil, nil) }
        }
    }

    func presentationAnchor(for session: ASWebAuthenticationSession) -> ASPresentationAnchor {
        let scenes = UIApplication.shared.connectedScenes.compactMap { $0 as? UIWindowScene }
        return scenes.flatMap(\.windows).first(where: \.isKeyWindow) ?? ASPresentationAnchor(windowScene: scenes[0])
    }
}
