//go:build !darwin

package fskit

func mountTable() (map[string]bool, error) { return nil, nil }
