package migrate

func IsCallback(stmt string) (name string) {
	return isCallback(stmt)
}

func TrimComments(stmt string) string {
	return trimComments(stmt)
}
