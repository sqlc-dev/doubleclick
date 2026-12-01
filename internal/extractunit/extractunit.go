// Package extractunit knows the units of EXTRACT(unit FROM expr).
package extractunit

import "strings"

// extractUnits maps the units accepted by EXTRACT(unit FROM expr) to their
// canonical names: the interval kinds with their aliases, and the
// PostgreSQL-compatible extract-only units.
var extractUnits = map[string]string{
	"NANOSECOND": "NANOSECOND", "NANOSECONDS": "NANOSECOND", "SQL_TSI_NANOSECOND": "NANOSECOND", "NS": "NANOSECOND",
	"MICROSECOND": "MICROSECOND", "MICROSECONDS": "MICROSECOND", "SQL_TSI_MICROSECOND": "MICROSECOND",
	"MILLISECOND": "MILLISECOND", "MILLISECONDS": "MILLISECOND", "SQL_TSI_MILLISECOND": "MILLISECOND", "MS": "MILLISECOND",
	"SECOND": "SECOND", "SECONDS": "SECOND", "SQL_TSI_SECOND": "SECOND", "SS": "SECOND", "S": "SECOND",
	"MINUTE": "MINUTE", "MINUTES": "MINUTE", "SQL_TSI_MINUTE": "MINUTE", "MI": "MINUTE", "N": "MINUTE",
	"HOUR": "HOUR", "HOURS": "HOUR", "SQL_TSI_HOUR": "HOUR", "HH": "HOUR", "H": "HOUR",
	"DAY": "DAY", "DAYS": "DAY", "SQL_TSI_DAY": "DAY", "DD": "DAY", "D": "DAY",
	"WEEK": "WEEK", "WEEKS": "WEEK", "SQL_TSI_WEEK": "WEEK", "WK": "WEEK", "WW": "WEEK",
	"MONTH": "MONTH", "MONTHS": "MONTH", "SQL_TSI_MONTH": "MONTH", "MM": "MONTH", "M": "MONTH",
	"QUARTER": "QUARTER", "QUARTERS": "QUARTER", "SQL_TSI_QUARTER": "QUARTER", "QQ": "QUARTER", "Q": "QUARTER",
	"YEAR": "YEAR", "YEARS": "YEAR", "SQL_TSI_YEAR": "YEAR", "YYYY": "YEAR", "YY": "YEAR",
	"EPOCH": "EPOCH", "DOW": "DOW", "DOY": "DOY", "ISODOW": "ISODOW", "ISOYEAR": "ISOYEAR",
	"CENTURY": "CENTURY", "DECADE": "DECADE", "MILLENNIUM": "MILLENNIUM",
	"TIMEZONE_HOUR": "TIMEZONE_HOUR", "TIMEZONE_MINUTE": "TIMEZONE_MINUTE",
}

// Canonical returns the canonical name of an EXTRACT unit, matched
// case-insensitively, and whether it is one.
func Canonical(s string) (string, bool) {
	u, ok := extractUnits[strings.ToUpper(s)]
	return u, ok
}
