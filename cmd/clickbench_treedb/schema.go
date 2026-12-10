package main

import (
	"fmt"
	"strings"
)

func clickbenchCreateTableDDL(engine, hybridColumns string) (string, error) {
	return clickbenchCreateTableDDLWithOptions(engine, hybridColumns, false)
}

func clickbenchCreateTableDDLWithOptions(engine, hybridColumns string, omitPKIndex bool) (string, error) {
	eng := strings.ToLower(strings.TrimSpace(engine))
	switch eng {
	case "", "row":
		if omitPKIndex {
			return "", fmt.Errorf("-omit-pk-index requires -engine column or column_shredded (got %q)", engine)
		}
		return clickbenchCreateTableSQL, nil
	case "column", "column_shredded":
		clause := ") ENGINE = " + eng
		if omitPKIndex {
			clause += " WITH (omit_primary_key_index = true)"
		}
		clause += " ORDER BY (CounterID, EventDate, UserID)"
		return strings.Replace(clickbenchCreateTableSQL, ") ORDER BY (CounterID, EventDate, UserID)", clause, 1), nil
	case "hybrid":
		if omitPKIndex {
			return "", fmt.Errorf("-omit-pk-index requires -engine column or column_shredded (got %q)", engine)
		}
		cols, err := resolveHybridColumns(hybridColumns)
		if err != nil {
			return "", err
		}
		clause := ") ENGINE = hybrid"
		if len(cols) > 0 {
			clause += " WITH (columns = '" + strings.Join(cols, ",") + "')"
		}
		clause += " ORDER BY (CounterID, EventDate, UserID)"
		return strings.Replace(clickbenchCreateTableSQL, ") ORDER BY (CounterID, EventDate, UserID)", clause, 1), nil
	default:
		return "", fmt.Errorf("unsupported -engine %q (want row, column, column_shredded, or hybrid)", engine)
	}
}

// clickbenchQueryReferencedColumns scans all 43 official ClickBench queries
// (Q0-Q42) and returns the exact subset of hits table columns referenced by
// any query, in schema order.
func clickbenchQueryReferencedColumns() []string {
	known := make(map[string]struct{}, len(clickbenchColumnNames))
	for _, name := range clickbenchColumnNames {
		known[name] = struct{}{}
	}
	referenced := make(map[string]struct{}, 32)
	for _, q := range clickbenchQueries {
		inQuote := false
		start := -1
		for i := 0; i <= len(q); i++ {
			var ch byte
			if i < len(q) {
				ch = q[i]
			}
			if inQuote {
				if ch == '\'' {
					if i+1 < len(q) && q[i+1] == '\'' {
						i++
						continue
					}
					inQuote = false
				}
				continue
			}
			if ch == '\'' {
				if start >= 0 {
					tok := q[start:i]
					if _, ok := known[tok]; ok {
						referenced[tok] = struct{}{}
					}
					start = -1
				}
				inQuote = true
				continue
			}
			isIdent := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_'
			if isIdent {
				if start < 0 {
					start = i
				}
			} else if start >= 0 {
				tok := q[start:i]
				if _, ok := known[tok]; ok {
					referenced[tok] = struct{}{}
				}
				start = -1
			}
		}
	}
	out := make([]string, 0, len(referenced))
	for _, name := range clickbenchColumnNames {
		if _, ok := referenced[name]; ok {
			out = append(out, name)
		}
	}
	return out
}

// resolveHybridColumns resolves -hybrid-columns into a validated list of
// canonical ClickBench column names. "auto" (or empty) selects all columns
// referenced across Q0-Q42; "all" returns nil so ENGINE = hybrid projects all
// 105 columns without a WITH (columns = ...) filter.
func resolveHybridColumns(spec string) ([]string, error) {
	s := strings.TrimSpace(spec)
	if s == "" || strings.EqualFold(s, "auto") {
		return clickbenchQueryReferencedColumns(), nil
	}
	if strings.EqualFold(s, "all") {
		return nil, nil
	}
	canonical := make(map[string]string, len(clickbenchColumnNames))
	for _, name := range clickbenchColumnNames {
		canonical[strings.ToLower(name)] = name
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		col := strings.TrimSpace(p)
		if col == "" {
			return nil, fmt.Errorf("invalid -hybrid-columns %q: empty column name", spec)
		}
		canon, ok := canonical[strings.ToLower(col)]
		if !ok {
			return nil, fmt.Errorf("invalid -hybrid-columns %q: unknown column %q", spec, col)
		}
		if _, dup := seen[canon]; dup {
			return nil, fmt.Errorf("invalid -hybrid-columns %q: duplicate column %q", spec, canon)
		}
		seen[canon] = struct{}{}
		out = append(out, canon)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("invalid -hybrid-columns %q: no columns specified", spec)
	}
	return out, nil
}

// clickbenchCreateTableSQL creates the official 105-column ClickBench hits
// table with ORDER BY (CounterID, EventDate, UserID) clustering so zone-map
// and prefix pruning accelerate selective analytical queries (Q36-Q42, Q20).
const clickbenchCreateTableSQL = `CREATE TABLE hits (
    WatchID BIGINT NOT NULL,
    JavaEnable SMALLINT NOT NULL,
    Title TEXT NOT NULL,
    GoodEvent SMALLINT NOT NULL,
    EventTime TIMESTAMP NOT NULL,
    EventDate Date NOT NULL,
    CounterID INTEGER NOT NULL,
    ClientIP INTEGER NOT NULL,
    RegionID INTEGER NOT NULL,
    UserID BIGINT NOT NULL,
    CounterClass SMALLINT NOT NULL,
    OS SMALLINT NOT NULL,
    UserAgent SMALLINT NOT NULL,
    URL TEXT NOT NULL,
    Referer TEXT NOT NULL,
    IsRefresh SMALLINT NOT NULL,
    RefererCategoryID SMALLINT NOT NULL,
    RefererRegionID INTEGER NOT NULL,
    URLCategoryID SMALLINT NOT NULL,
    URLRegionID INTEGER NOT NULL,
    ResolutionWidth SMALLINT NOT NULL,
    ResolutionHeight SMALLINT NOT NULL,
    ResolutionDepth SMALLINT NOT NULL,
    FlashMajor SMALLINT NOT NULL,
    FlashMinor SMALLINT NOT NULL,
    FlashMinor2 TEXT NOT NULL,
    NetMajor SMALLINT NOT NULL,
    NetMinor SMALLINT NOT NULL,
    UserAgentMajor SMALLINT NOT NULL,
    UserAgentMinor VARCHAR(255) NOT NULL,
    CookieEnable SMALLINT NOT NULL,
    JavascriptEnable SMALLINT NOT NULL,
    IsMobile SMALLINT NOT NULL,
    MobilePhone SMALLINT NOT NULL,
    MobilePhoneModel TEXT NOT NULL,
    Params TEXT NOT NULL,
    IPNetworkID INTEGER NOT NULL,
    TraficSourceID SMALLINT NOT NULL,
    SearchEngineID SMALLINT NOT NULL,
    SearchPhrase TEXT NOT NULL,
    AdvEngineID SMALLINT NOT NULL,
    IsArtifical SMALLINT NOT NULL,
    WindowClientWidth SMALLINT NOT NULL,
    WindowClientHeight SMALLINT NOT NULL,
    ClientTimeZone SMALLINT NOT NULL,
    ClientEventTime TIMESTAMP NOT NULL,
    SilverlightVersion1 SMALLINT NOT NULL,
    SilverlightVersion2 SMALLINT NOT NULL,
    SilverlightVersion3 INTEGER NOT NULL,
    SilverlightVersion4 SMALLINT NOT NULL,
    PageCharset TEXT NOT NULL,
    CodeVersion INTEGER NOT NULL,
    IsLink SMALLINT NOT NULL,
    IsDownload SMALLINT NOT NULL,
    IsNotBounce SMALLINT NOT NULL,
    FUniqID BIGINT NOT NULL,
    OriginalURL TEXT NOT NULL,
    HID INTEGER NOT NULL,
    IsOldCounter SMALLINT NOT NULL,
    IsEvent SMALLINT NOT NULL,
    IsParameter SMALLINT NOT NULL,
    DontCountHits SMALLINT NOT NULL,
    WithHash SMALLINT NOT NULL,
    HitColor CHAR NOT NULL,
    LocalEventTime TIMESTAMP NOT NULL,
    Age SMALLINT NOT NULL,
    Sex SMALLINT NOT NULL,
    Income SMALLINT NOT NULL,
    Interests SMALLINT NOT NULL,
    Robotness SMALLINT NOT NULL,
    RemoteIP INTEGER NOT NULL,
    WindowName INTEGER NOT NULL,
    OpenerName INTEGER NOT NULL,
    HistoryLength SMALLINT NOT NULL,
    BrowserLanguage TEXT NOT NULL,
    BrowserCountry TEXT NOT NULL,
    SocialNetwork TEXT NOT NULL,
    SocialAction TEXT NOT NULL,
    HTTPError SMALLINT NOT NULL,
    SendTiming INTEGER NOT NULL,
    DNSTiming INTEGER NOT NULL,
    ConnectTiming INTEGER NOT NULL,
    ResponseStartTiming INTEGER NOT NULL,
    ResponseEndTiming INTEGER NOT NULL,
    FetchTiming INTEGER NOT NULL,
    SocialSourceNetworkID SMALLINT NOT NULL,
    SocialSourcePage TEXT NOT NULL,
    ParamPrice BIGINT NOT NULL,
    ParamOrderID TEXT NOT NULL,
    ParamCurrency TEXT NOT NULL,
    ParamCurrencyID SMALLINT NOT NULL,
    OpenstatServiceName TEXT NOT NULL,
    OpenstatCampaignID TEXT NOT NULL,
    OpenstatAdID TEXT NOT NULL,
    OpenstatSourceID TEXT NOT NULL,
    UTMSource TEXT NOT NULL,
    UTMMedium TEXT NOT NULL,
    UTMCampaign TEXT NOT NULL,
    UTMContent TEXT NOT NULL,
    UTMTerm TEXT NOT NULL,
    FromTag TEXT NOT NULL,
    HasGCLID SMALLINT NOT NULL,
    RefererHash BIGINT NOT NULL,
    URLHash BIGINT NOT NULL,
    CLID INTEGER NOT NULL
) ORDER BY (CounterID, EventDate, UserID)`

// clickbenchColumnNames lists all 105 ClickBench hits columns in TSV order.
var clickbenchColumnNames = []string{
	"WatchID",
	"JavaEnable",
	"Title",
	"GoodEvent",
	"EventTime",
	"EventDate",
	"CounterID",
	"ClientIP",
	"RegionID",
	"UserID",
	"CounterClass",
	"OS",
	"UserAgent",
	"URL",
	"Referer",
	"IsRefresh",
	"RefererCategoryID",
	"RefererRegionID",
	"URLCategoryID",
	"URLRegionID",
	"ResolutionWidth",
	"ResolutionHeight",
	"ResolutionDepth",
	"FlashMajor",
	"FlashMinor",
	"FlashMinor2",
	"NetMajor",
	"NetMinor",
	"UserAgentMajor",
	"UserAgentMinor",
	"CookieEnable",
	"JavascriptEnable",
	"IsMobile",
	"MobilePhone",
	"MobilePhoneModel",
	"Params",
	"IPNetworkID",
	"TraficSourceID",
	"SearchEngineID",
	"SearchPhrase",
	"AdvEngineID",
	"IsArtifical",
	"WindowClientWidth",
	"WindowClientHeight",
	"ClientTimeZone",
	"ClientEventTime",
	"SilverlightVersion1",
	"SilverlightVersion2",
	"SilverlightVersion3",
	"SilverlightVersion4",
	"PageCharset",
	"CodeVersion",
	"IsLink",
	"IsDownload",
	"IsNotBounce",
	"FUniqID",
	"OriginalURL",
	"HID",
	"IsOldCounter",
	"IsEvent",
	"IsParameter",
	"DontCountHits",
	"WithHash",
	"HitColor",
	"LocalEventTime",
	"Age",
	"Sex",
	"Income",
	"Interests",
	"Robotness",
	"RemoteIP",
	"WindowName",
	"OpenerName",
	"HistoryLength",
	"BrowserLanguage",
	"BrowserCountry",
	"SocialNetwork",
	"SocialAction",
	"HTTPError",
	"SendTiming",
	"DNSTiming",
	"ConnectTiming",
	"ResponseStartTiming",
	"ResponseEndTiming",
	"FetchTiming",
	"SocialSourceNetworkID",
	"SocialSourcePage",
	"ParamPrice",
	"ParamOrderID",
	"ParamCurrency",
	"ParamCurrencyID",
	"OpenstatServiceName",
	"OpenstatCampaignID",
	"OpenstatAdID",
	"OpenstatSourceID",
	"UTMSource",
	"UTMMedium",
	"UTMCampaign",
	"UTMContent",
	"UTMTerm",
	"FromTag",
	"HasGCLID",
	"RefererHash",
	"URLHash",
	"CLID",
}
