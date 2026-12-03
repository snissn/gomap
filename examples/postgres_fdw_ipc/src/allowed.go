package main

import (
	"net"
	"strconv"
)

func privateTCP(v string) bool {
	h, p, e := net.SplitHostPort(v)
	if e != nil || h != "127.0.0.1" {
		return false
	}
	n, e := strconv.Atoi(p)
	return e == nil && (n == 0 || (n >= 1024 && n <= 65535))
}
