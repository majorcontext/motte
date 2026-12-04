//go:build !darwin && !linux

package fsbench

import "errors"

func syncAll() error { return errors.ErrUnsupported }

func osVersion() string { return "" }

func fsType(string) (string, error) { return "", errors.ErrUnsupported }
