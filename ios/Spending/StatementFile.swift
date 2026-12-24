import Foundation

/// A bank or card statement to import, read into memory.
struct StatementFile: Identifiable, Equatable {
    static let maxBytes = 25 * 1024 * 1024

    let id = UUID()
    let name: String
    let data: Data

    init(name: String, data: Data) {
        self.name = name
        self.data = data
    }

    /// Reads a file picked in Files or opened from another app.
    init(url: URL) throws {
        let scoped = url.startAccessingSecurityScopedResource()
        defer { if scoped { url.stopAccessingSecurityScopedResource() } }
        guard ["pdf", "csv"].contains(url.pathExtension.lowercased()) else {
            throw APIError.message("\(url.lastPathComponent) isn't a PDF or CSV statement.")
        }
        let data = try Data(contentsOf: url)
        guard data.count <= Self.maxBytes else {
            throw APIError.message("\(url.lastPathComponent) is too large to import.")
        }
        self.init(name: url.lastPathComponent, data: data)
    }

    static func multipartBody(_ files: [StatementFile], boundary: String) -> Data {
        var body = Data()
        for file in files {
            let name = file.name.replacingOccurrences(of: "\"", with: "%22")
                .components(separatedBy: .newlines).joined(separator: " ")
            let type = name.lowercased().hasSuffix(".pdf") ? "application/pdf" : "text/csv"
            body.append(Data("--\(boundary)\r\nContent-Disposition: form-data; name=\"files\"; filename=\"\(name)\"\r\nContent-Type: \(type)\r\n\r\n".utf8))
            body.append(file.data)
            body.append(Data("\r\n".utf8))
        }
        body.append(Data("--\(boundary)--\r\n".utf8))
        return body
    }
}
