//go:build linux

package linux_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

type kubeletMsgs struct {
	infoReq, info, status, statusReply protoreflect.MessageDescriptor
}

// kubeletAPI describes the messages of the registration service of the kubelet (package pluginregistration) at run
// time, so that the test needs no module of the kubelet.
func kubeletAPI(t *testing.T) kubeletMsgs {
	t.Helper()
	field := func(name string, n int32, typ descriptorpb.FieldDescriptorProto_Type, label descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{Name: &name, Number: &n, Type: &typ, Label: &label}
	}
	one, many := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	str, boolean := descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_BOOL
	msg := func(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
		return &descriptorpb.DescriptorProto{Name: &name, Field: fields}
	}
	name, pkg, syntax := "registration.proto", "pluginregistration", "proto3"
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{Name: &name, Package: &pkg, Syntax: &syntax, MessageType: []*descriptorpb.DescriptorProto{
		msg("InfoRequest"),
		msg("PluginInfo", field("type", 1, str, one), field("name", 2, str, one), field("endpoint", 3, str, one), field("supported_versions", 4, str, many)),
		msg("RegistrationStatus", field("plugin_registered", 1, boolean, one), field("error", 2, str, one)),
		msg("RegistrationStatusResponse"),
	}}, nil)
	mustf(t, err, "describe the registration service")
	m := fd.Messages()
	return kubeletMsgs{m.ByName("InfoRequest"), m.ByName("PluginInfo"), m.ByName("RegistrationStatus"), m.ByName("RegistrationStatusResponse")}
}

type pluginInfo struct{ Type, Name, Endpoint string }

// kubeletRegisters does what the kubelet does with a socket in its registration directory: it calls GetInfo and then
// NotifyRegistrationStatus with a successful status, and it returns what the registrar said.
func kubeletRegisters(t *testing.T, sock string) pluginInfo {
	t.Helper()
	api := kubeletAPI(t)
	conn, err := grpc.NewClient("unix:"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	mustf(t, err, "dial the registration socket")
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second) //lint:allow wallclock a registrar that does not answer has no event
	defer cancel()
	reply := dynamicpb.NewMessage(api.info)
	mustf(t, conn.Invoke(ctx, "/pluginregistration.Registration/GetInfo", dynamicpb.NewMessage(api.infoReq), reply, grpc.WaitForReady(true)), "GetInfo of the registrar")
	str := func(name string) string { return reply.Get(api.info.Fields().ByName(protoreflect.Name(name))).String() }
	status := dynamicpb.NewMessage(api.status)
	status.Set(api.status.Fields().ByName("plugin_registered"), protoreflect.ValueOfBool(true))
	mustf(t, conn.Invoke(ctx, "/pluginregistration.Registration/NotifyRegistrationStatus", status, dynamicpb.NewMessage(api.statusReply)), "NotifyRegistrationStatus")
	return pluginInfo{str("type"), str("name"), str("endpoint")}
}
