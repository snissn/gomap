// Package main builds the private C bridge only with -tags postgres_fdw and cgo.
// Ordinary GoMap builds do not depend on PostgreSQL libraries or headers.
package main

func main() {}
