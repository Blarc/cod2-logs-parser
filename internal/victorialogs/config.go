package victorialogs

// Config holds connection parameters for a VictoriaLogs instance.
type Config struct {
	URL      string
	Query    string
	Username string
	Password string
	Start    string
	End      string
}
