package dns

// Stats is a detached operations snapshot. Query counters have bounded labels:
// unknown wire types/codes are aggregated rather than retaining arbitrary input.
type Stats struct {
	Enabled        bool              `json:"enabled"`
	ListenAddr     string            `json:"listen_addr"`
	Zone           string            `json:"zone"`
	ReverseZone    string            `json:"reverse_zone"`
	ZoneSerial     map[string]uint32 `json:"zone_serial"`
	StaticRecords  int               `json:"static_records"`
	DynamicRecords int               `json:"dynamic_records"`
	QueriesTotal   uint64            `json:"queries_total"`
	AXFRTotal      uint64            `json:"axfr_total"`
	NotifyTotal    uint64            `json:"notify_total"`
	Queries        []QueryCounter    `json:"-"`
	AXFR           map[string]uint64 `json:"-"`
	Notify         map[string]uint64 `json:"-"`
}
type QueryCounter struct {
	QType, RCode, Proto string
	Total               uint64
}
