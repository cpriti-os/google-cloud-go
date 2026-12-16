package udsthin

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	pb "poc/gothin/udsthin/gcscorepb"
)

// rawChunk is a ReadChunk decoded WITHOUT copying the payload: `parts`
// reference the gRPC receive buffers directly (the same trick the native SDK's
// bytesCodecV2 uses). The caller must call release() once consumed.
type rawChunk struct {
	parts   [][]byte
	meta    *pb.ObjectMeta
	release func()
}

// rawCodec decodes ReadChunk/ShmChunk responses by walking the protobuf wire
// format over the mem.BufferSlice; everything else goes through the stock
// proto codec.
type rawCodec struct{ base encoding.CodecV2 }

const rawCodecName = "proto" // registered as the default so stubs pick it up

func (c rawCodec) Name() string { return rawCodecName }

func (c rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	if wr, ok := v.(*pb.WriteRequest); ok {
		if d, ok := wr.Msg.(*pb.WriteRequest_Data); ok {
			if len(d.Data) == 0 {
				return nil, nil
			}
			// Field 2 (bytes data), wire type 2 (BytesType) -> tag = 0x12.
			hdr := make([]byte, 0, 10)
			hdr = protowire.AppendTag(hdr, 2, protowire.BytesType)
			hdr = protowire.AppendVarint(hdr, uint64(len(d.Data)))
			return mem.BufferSlice{
				mem.SliceBuffer(hdr),
				mem.SliceBuffer(d.Data),
			}, nil
		}
	}
	return c.base.Marshal(v)
}

func unmarshalSingleBuffer(b []byte, rc *rawChunk) (bool, error) {
	rc.parts = rc.parts[:0]
	rc.meta = nil
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return false, nil
		}
		b = b[n:]
		switch typ {
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return false, nil
			}
			b = b[m:]
			switch num {
			case 1:
				rc.parts = append(rc.parts, v)
			case 2, 3:
				meta := &pb.ObjectMeta{}
				if err := proto.Unmarshal(v, meta); err != nil {
					return true, err
				}
				rc.meta = meta
			}
		case protowire.VarintType:
			_, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return false, nil
			}
			b = b[m:]
		case protowire.Fixed32Type:
			_, m := protowire.ConsumeFixed32(b)
			if m < 0 {
				return false, nil
			}
			b = b[m:]
		case protowire.Fixed64Type:
			_, m := protowire.ConsumeFixed64(b)
			if m < 0 {
				return false, nil
			}
			b = b[m:]
		default:
			return false, nil
		}
	}
	return true, nil
}

func (c rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	rc, ok := v.(*rawChunk)
	if !ok {
		return c.base.Unmarshal(data, v)
	}
	// Keep the buffers alive beyond this call; released by the reader.
	data.Ref()
	rc.release = data.Free
	if len(data) == 1 {
		if ok, err := unmarshalSingleBuffer(data[0].ReadOnlyData(), rc); ok {
			return err
		}
	}
	// Zero-allocation cursor directly over mem.BufferSlice (avoids per-field slice & closure allocs).
	si, so := 0, 0
	var cur []byte
	if len(data) > 0 {
		cur = data[0].ReadOnlyData()
	}
	advance := func() bool {
		for so >= len(cur) {
			si++
			if si >= len(data) {
				cur = nil
				so = 0
				return false
			}
			cur = data[si].ReadOnlyData()
			so = 0
		}
		return true
	}
	readVarint := func() (uint64, bool, error) {
		if !advance() {
			return 0, false, nil
		}
		// Fast path: varint contained in current segment.
		if v, m := protowire.ConsumeVarint(cur[so:]); m > 0 {
			so += m
			return v, true, nil
		}
		var x uint64
		var shift uint
		for i := 0; i < 10; i++ {
			if !advance() {
				return 0, false, fmt.Errorf("rawcodec: truncated varint")
			}
			b := cur[so]
			so++
			x |= uint64(b&0x7f) << shift
			if b < 0x80 {
				return x, true, nil
			}
			shift += 7
		}
		return 0, false, fmt.Errorf("rawcodec: varint overflow")
	}
	skipN := func(n int) error {
		for n > 0 {
			if !advance() {
				return fmt.Errorf("rawcodec: truncated field")
			}
			k := min(len(cur)-so, n)
			so += k
			n -= k
		}
		return nil
	}
	if cap(rc.parts) < len(data) {
		rc.parts = make([][]byte, 0, len(data))
	} else {
		rc.parts = rc.parts[:0]
	}
	rc.meta = nil
	for {
		tag, ok, err := readVarint()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		num, typ := protowire.DecodeTag(tag)
		switch typ {
		case protowire.BytesType:
			l, ok, err := readVarint()
			if err != nil || !ok {
				return fmt.Errorf("rawcodec: truncated bytes length")
			}
			rem := int(l)
			switch num {
			case 1: // data (repeated bytes) — alias directly into rc.parts without intermediate slice alloc
				for rem > 0 {
					if !advance() {
						return fmt.Errorf("rawcodec: truncated bytes field")
					}
					k := min(len(cur)-so, rem)
					rc.parts = append(rc.parts, cur[so:so+k])
					so += k
					rem -= k
				}
			case 2, 3: // meta (ReadChunk uses 2, ShmChunk uses 3)
				buf := make([]byte, 0, rem)
				for rem > 0 {
					if !advance() {
						return fmt.Errorf("rawcodec: truncated meta field")
					}
					k := min(len(cur)-so, rem)
					buf = append(buf, cur[so:so+k]...)
					so += k
					rem -= k
				}
				m := &pb.ObjectMeta{}
				if err := proto.Unmarshal(buf, m); err != nil {
					return err
				}
				rc.meta = m
			default:
				if err := skipN(rem); err != nil {
					return err
				}
			}
		case protowire.VarintType:
			if _, ok, err := readVarint(); err != nil || !ok {
				return fmt.Errorf("rawcodec: truncated varint value")
			}
		case protowire.Fixed32Type:
			if err := skipN(4); err != nil {
				return err
			}
		case protowire.Fixed64Type:
			if err := skipN(8); err != nil {
				return err
			}
		default:
			return fmt.Errorf("rawcodec: unsupported wire type %d", typ)
		}
	}
	return nil
}

func init() {
	base := encoding.GetCodecV2("proto")
	encoding.RegisterCodecV2(rawCodec{base: base})
}
