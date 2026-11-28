package postgres

// TargetURLVariable returns an empty variable for libpq, which uses PG* settings.
func TargetURLVariable(target string) (string, bool) {
	switch target {
	case "direct":
		return "GENGO_DIRECT_DATABASE_URL", true
	case "shared":
		return "GENGO_TRANSACTION_DATABASE_URL", true
	case "dedicated":
		return "GENGO_DEDICATED_DATABASE_URL", true
	case "libpq":
		return "", true
	default:
		return "", false
	}
}
