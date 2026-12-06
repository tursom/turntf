package mesh

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

type streamHeaderTestCodec struct{ protoCodec }

func TestStreamRoutingHeaderMatchesConfiguredCodec(t *testing.T) {
	for _, codec := range []EnvelopeCodec{protoCodec{}, &protoCodec{}, streamHeaderTestCodec{}} {
		for _, epoch := range []uint64{0, 1, 1<<63 + 100} {
			frame := testStreamFrame(streamFrameKindData, epoch, 500, string(bytes.Repeat([]byte("data"), 32<<10)))
			unknown := protowire.AppendTag(nil, 100, protowire.VarintType)
			frame.ProtoReflect().SetUnknown(protowire.AppendVarint(unknown, 500))
			raw, err := codec.Encode(&ClusterEnvelope{Body: &ClusterEnvelope_StreamFrame{StreamFrame: frame}})
			if err != nil {
				t.Fatal(err)
			}
			header, err := streamRoutingHeader(codec, raw)
			if err != nil || header == nil || !bytes.Equal(header.StreamId, frame.StreamId) || header.Kind != frame.Kind || header.Epoch != frame.Epoch {
				t.Fatalf("routing header mismatch: header=%v err=%v", header, err)
			}
			if _, custom := codec.(streamHeaderTestCodec); !custom && len(header.Payload) != 0 {
				t.Fatal("protobuf fast path copied business payload")
			}
			// 非标准单字段信封走 Codec 回退，仍保留相同亲和标识。
			raw = protowire.AppendTag(raw, 100, protowire.VarintType)
			raw = protowire.AppendVarint(raw, 1)
			header, err = streamRoutingHeader(codec, raw)
			if err != nil || header == nil || header.Epoch != epoch {
				t.Fatalf("codec fallback: %v %v", header, err)
			}
		}
	}
}

func TestStreamRoutingHeaderRejectsMalformedWireData(t *testing.T) {
	wrap := func(body []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, 19, protowire.BytesType), body)
	}
	for _, raw := range [][]byte{
		{0xff}, wrap([]byte{0}), wrap([]byte{0x0a, 20, 1}), wrap([]byte{0x10, 0xff}),
	} {
		if _, err := streamRoutingHeader(protoCodec{}, raw); err == nil {
			t.Fatalf("accepted invalid header %x", raw)
		}
	}
}
