package main

import (
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
)

// Without an instance id the replicas of a deployment export one series, and a backend drops their histograms.
func TestTelemetryResourceNamesTheInstance(t *testing.T) {
	t.Parallel()
	base := resource.NewSchemaless(attribute.String("service.name", "motte"))
	if v, _ := withInstance(base, "a").Set().Value(instanceIDKey); v.AsString() != "a" {
		t.Errorf("instance id %q, want a", v.AsString())
	}
	set := resource.NewSchemaless(instanceIDKey.String("pod-1"))
	if v, _ := withInstance(set, "a").Set().Value(instanceIDKey); v.AsString() != "pod-1" {
		t.Errorf("instance id %q, want the one that the environment set", v.AsString())
	}
}
