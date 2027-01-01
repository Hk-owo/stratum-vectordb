package service

// quantizer_mapping_test.go — round-trips the KB quantizer mapping
// between the console-facing proto enum (QUANTIZER_*) and the short
// internal name stored in KnowledgeBaseMeta (docs/参考/历史/Stratum_设计文档v12.md 2.4).

import (
	"testing"

	pb "stratum/api/proto/stratum"
	"stratum/internal/wire"
)

func TestQuantizerMappingRoundTrip(t *testing.T) {
	cases := map[string]pb.QuantizerType{
		"FP16": pb.QuantizerType_QUANTIZER_FP16,
		"SQ8":  pb.QuantizerType_QUANTIZER_SQ8,
	}
	for short, want := range cases {
		if got := quantizerToProto(short); got != want {
			t.Errorf("quantizerToProto(%q) = %v, want %v", short, got, want)
		}
		if back := wire.QuantizerFromProto(want); back != short {
			t.Errorf("wire.QuantizerFromProto(%v) = %q, want %q", want, back, short)
		}
	}
}

func TestQuantizerMappingDefaults(t *testing.T) {
	// Unknown / unset values fall back to FP16.
	if got := wire.QuantizerFromProto(pb.QuantizerType_QUANTIZER_FP16); got != "FP16" {
		t.Errorf("FP16 → %q, want FP16", got)
	}
	if got := quantizerToProto(""); got != pb.QuantizerType_QUANTIZER_FP16 {
		t.Errorf("unknown short name → %v, want FP16", got)
	}
}
