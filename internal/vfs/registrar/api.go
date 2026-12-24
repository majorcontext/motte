//go:build linux

package registrar

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// The registration service of the kubelet, pluginregistration.Registration v1, is described at run time: its Go module
// brings the API machinery of Kubernetes into the module graph for four small messages.
var infoRequest, pluginInfo, registrationStatus, statusResponse = func() (a, b, c, d protoreflect.MessageDescriptor) {
	field := func(name string, n int32, typ descriptorpb.FieldDescriptorProto_Type, label descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{Name: &name, Number: &n, Type: &typ, Label: &label}
	}
	one, many := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	str, boolean := descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_BOOL
	msg := func(name string, fields ...*descriptorpb.FieldDescriptorProto) *descriptorpb.DescriptorProto {
		return &descriptorpb.DescriptorProto{Name: &name, Field: fields}
	}
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("registration.proto"), Package: proto.String("pluginregistration"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			msg("InfoRequest"),
			msg("PluginInfo", field("type", 1, str, one), field("name", 2, str, one), field("endpoint", 3, str, one), field("supported_versions", 4, str, many)),
			msg("RegistrationStatus", field("plugin_registered", 1, boolean, one), field("error", 2, str, one)),
			msg("RegistrationStatusResponse"),
		}}, nil)
	if err != nil {
		panic(err)
	}
	m := fd.Messages()
	return m.Get(0), m.Get(1), m.Get(2), m.Get(3)
}()

func method(name string, in protoreflect.MessageDescriptor, answer func(*dynamicpb.Message) proto.Message) grpc.MethodDesc {
	return grpc.MethodDesc{MethodName: name, Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
		req := dynamicpb.NewMessage(in)
		if err := dec(req); err != nil {
			return nil, err
		}
		return answer(req), nil
	}}
}

func newServer(driver, endpoint string, asked func(), status func(ok bool, reason string)) *grpc.Server {
	s := grpc.NewServer()
	s.RegisterService(&grpc.ServiceDesc{ServiceName: "pluginregistration.Registration", Methods: []grpc.MethodDesc{
		method("GetInfo", infoRequest, func(*dynamicpb.Message) proto.Message {
			asked()
			info, f := dynamicpb.NewMessage(pluginInfo), pluginInfo.Fields()
			info.Set(f.ByName("type"), protoreflect.ValueOfString("CSIPlugin"))
			info.Set(f.ByName("name"), protoreflect.ValueOfString(driver))
			info.Set(f.ByName("endpoint"), protoreflect.ValueOfString(endpoint))
			info.Mutable(f.ByName("supported_versions")).List().Append(protoreflect.ValueOfString("1.0.0"))
			return info
		}),
		method("NotifyRegistrationStatus", registrationStatus, func(req *dynamicpb.Message) proto.Message {
			f := registrationStatus.Fields()
			status(req.Get(f.ByName("plugin_registered")).Bool(), req.Get(f.ByName("error")).String())
			return dynamicpb.NewMessage(statusResponse)
		}),
	}}, nil)
	return s
}
