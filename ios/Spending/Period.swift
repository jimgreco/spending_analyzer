import Foundation

/// Inclusive calendar days, `yyyy-MM-dd`. A nil end is unbounded.
struct DateSpan: Hashable {
    var from: Date?
    var to: Date?

    var queryItems: [URLQueryItem] {
        [("date_from", from), ("date_to", to)].compactMap { name, date in
            date.map { URLQueryItem(name: name, value: Day.string($0)) }
        }
    }

    var label: String {
        guard let from, let to else { return "All time" }
        let style = Date.FormatStyle.dateTime.month(.abbreviated).day()
        let sameYear = Day.calendar.isDate(from, equalTo: to, toGranularity: .year)
            && Day.calendar.isDate(to, equalTo: .now, toGranularity: .year)
        let format = sameYear ? style : style.year()
        return "\(from.formatted(format)) – \(to.formatted(format))"
    }
}

enum Period: Hashable {
    case month(year: Int, month: Int)
    case last3Months
    case yearToDate
    case last12Months
    case all

    static func containing(_ date: Date) -> Period {
        let parts = Day.calendar.dateComponents([.year, .month], from: date)
        return .month(year: parts.year!, month: parts.month!)
    }

    static func current(today: Date = .now) -> Period { containing(today) }

    static func previousMonth(today: Date = .now) -> Period {
        containing(Day.adding(months: -1, to: Day.monthStart(today)))
    }

    /// First day of the month, for `.month` only.
    var monthStart: Date? {
        guard case .month(let year, let month) = self else { return nil }
        return Day.calendar.date(from: DateComponents(year: year, month: month, day: 1))
    }

    func shifted(months: Int) -> Period {
        guard let monthStart else { return self }
        return .containing(Day.adding(months: months, to: monthStart))
    }

    func label(today: Date = .now) -> String {
        switch self {
        case .month:
            guard let monthStart else { return "" }
            let sameYear = Day.calendar.isDate(monthStart, equalTo: today, toGranularity: .year)
            return monthStart.formatted(sameYear ? .dateTime.month(.wide) : .dateTime.month(.wide).year())
        case .last3Months: return "Last 3 months"
        case .yearToDate: return "Year to date"
        case .last12Months: return "Last 12 months"
        case .all: return "All time"
        }
    }

    func span(today: Date = .now) -> DateSpan {
        let end = Day.calendar.startOfDay(for: today)
        switch self {
        case .month:
            guard let start = monthStart else { return DateSpan() }
            return DateSpan(from: start, to: Day.monthEnd(start))
        case .last3Months: return DateSpan(from: Day.adding(months: -2, to: Day.monthStart(today)), to: end)
        case .yearToDate:
            return DateSpan(from: Day.calendar.dateInterval(of: .year, for: today)?.start, to: end)
        case .last12Months: return DateSpan(from: Day.adding(months: -11, to: Day.monthStart(today)), to: end)
        case .all: return DateSpan()
        }
    }

    /// The span to compare against. A month in progress compares with the same
    /// days of the month before, and the year with the same days last year, so a
    /// partial period is never measured against a whole one.
    func comparisonSpan(today: Date = .now) -> DateSpan? {
        let current = span(today: today)
        guard let from = current.from, let to = current.to else { return nil }
        switch self {
        case .month:
            let start = Day.adding(months: -1, to: from)
            let end = Day.monthEnd(start)
            guard self == .current(today: today) else { return DateSpan(from: start, to: end) }
            let day = Day.calendar.component(.day, from: today)
            // On the month's last day the whole previous month is the fair comparison.
            if Day.calendar.isDate(today, inSameDayAs: to) { return DateSpan(from: start, to: end) }
            return DateSpan(from: start, to: min(end, Day.adding(days: day - 1, to: start)))
        case .yearToDate:
            return DateSpan(from: Day.adding(months: -12, to: from), to: Day.adding(months: -12, to: to))
        case .last3Months, .last12Months:
            let days = Day.calendar.dateComponents([.day], from: from, to: to).day ?? 0
            let end = Day.adding(days: -1, to: from)
            return DateSpan(from: Day.adding(days: -days, to: end), to: end)
        case .all: return nil
        }
    }
}

/// Day arithmetic in the phone's time zone, always on the Gregorian calendar.
enum Day {
    static let calendar: Calendar = {
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = .current
        return calendar
    }()

    static func string(_ date: Date) -> String {
        let parts = calendar.dateComponents([.year, .month, .day], from: date)
        return String(format: "%04d-%02d-%02d", parts.year!, parts.month!, parts.day!)
    }

    static func date(_ string: String) -> Date? {
        let parts = string.prefix(10).split(separator: "-").compactMap { Int($0) }
        guard parts.count >= 2 else { return nil }
        return calendar.date(from: DateComponents(year: parts[0], month: parts[1], day: parts.count > 2 ? parts[2] : 1))
    }

    static func monthKey(_ date: Date) -> String { String(string(date).prefix(7)) }

    static func monthStart(_ date: Date) -> Date { calendar.dateInterval(of: .month, for: date)!.start }
    static func monthEnd(_ date: Date) -> Date { adding(days: -1, to: adding(months: 1, to: monthStart(date))) }
    static func adding(months: Int, to date: Date) -> Date { calendar.date(byAdding: .month, value: months, to: date)! }
    static func adding(days: Int, to date: Date) -> Date { calendar.date(byAdding: .day, value: days, to: date)! }
}

enum Money {
    static func exact(_ value: Double) -> String { value.formatted(.currency(code: "USD")) }
    static func rounded(_ value: Double) -> String {
        value.formatted(.currency(code: "USD").precision(.fractionLength(0)))
    }

    /// A list amount: charges plain, credits with a plus sign.
    static func signed(_ value: Double) -> String { value < 0 ? "+" + exact(-value) : exact(value) }
}
