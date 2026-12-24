//go:build linux

package main

import (
	"context"
	"errors"
	"flag"

	"go.majorcontext.com/motte/internal/vfs/registrar"
)

func init() { platformCommands["csi-registrar"] = runCSIRegistrar }

func runCSIRegistrar(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("csi-registrar", flag.ExitOnError)
	r := &registrar.Registrar{Log: logger}
	fl.StringVar(&r.Driver, "driver", "vfs.motte.dev", "CSI driver name")
	fl.StringVar(&r.Plugin, "csi-address", "/csi/csi.sock", "unix socket of the plugin")
	fl.StringVar(&r.Endpoint, "kubelet-registration-path", "", "path of the socket of the plugin on the host, for the kubelet")
	fl.StringVar(&r.Dir, "plugin-registration-path", "/registration", "registration directory of the kubelet")
	fl.StringVar(&r.ReadyFile, "ready-file", "/run/motte-registrar.ready", "file that exists while the node has a working registrar, for the readiness probe; it lies in the file system of the container")
	_ = fl.Parse(args)
	if r.Endpoint == "" {
		return errors.New("-kubelet-registration-path is required")
	}
	return r.Run(ctx)
}
