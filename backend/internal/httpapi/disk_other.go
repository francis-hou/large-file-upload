//go:build !darwin

package httpapi

import "fmt"

func freeBytes(path string) (int64, error) {
	return 0, fmt.Errorf("httpapi: free space is unavailable on this os")
}
