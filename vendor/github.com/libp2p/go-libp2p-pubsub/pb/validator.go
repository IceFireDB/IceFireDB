package pubsub_pb

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	rpcPublishFieldNumber protowire.Number = 2
	rpcPartialFieldNumber protowire.Number = 10

	msgDataFieldNumber protowire.Number = 2
)

// ValidateRawRPCControlMessageSize validates that all non-exempt bytes in a raw
// RPC do not exceed maxControlMessageSize.
//
// Only the encoded value of the effective Message.data field in each publish
// entry and a single PartialMessagesExtension field are exempt. All other
// framing, metadata, subscriptions, control messages, and unknown fields count
// toward the limit.
func ValidateRawRPCControlMessageSize(msg []byte, maxControlMessageSize int) error {
	budget, err := newControlBudget(maxControlMessageSize)
	if err != nil {
		return err
	}

	seenPartial := false
	for len(msg) > 0 {
		var f wireField
		f, msg, err = consumeWireField(msg)
		if err != nil {
			return err
		}

		var fieldControlSize int
		switch f.num {
		case rpcPartialFieldNumber:
			if f.typ != protowire.BytesType {
				return fmt.Errorf("invalid wire type for RPC partial field %d: got %d, want %d", f.num, f.typ, protowire.BytesType)
			}
			// Only a single PartialMessagesExtension field is exempt per RPC.
			if seenPartial {
				fieldControlSize = f.totalLen()
			}
			seenPartial = true

		case rpcPublishFieldNumber:
			fieldControlSize, err = publishControlSize(f)
			if err != nil {
				return err
			}

		default:
			fieldControlSize = f.totalLen()
		}

		if err := budget.add(fieldControlSize); err != nil {
			return err
		}
	}

	return nil
}

// controlBudget tracks cumulative non-exempt control bytes against a limit.
type controlBudget struct {
	used  int
	limit int
}

func newControlBudget(limit int) (controlBudget, error) {
	if limit < 0 {
		return controlBudget{}, fmt.Errorf("rpc control size exceeds max control message size: %d > %d", 0, limit)
	}
	return controlBudget{limit: limit}, nil
}

func (b *controlBudget) add(n int) error {
	if n < 0 {
		return fmt.Errorf("invalid negative control size delta: %d", n)
	}
	if n > b.limit-b.used {
		return fmt.Errorf("rpc control size exceeds max control message size: %d > %d", uint64(b.used)+uint64(n), b.limit)
	}
	b.used += n
	return nil
}

// wireField holds a single parsed protobuf field whose value slice is strictly
// capacity-bounded to the field's own bytes so nested parsers can never read
// past the field boundary.
type wireField struct {
	num    protowire.Number
	typ    protowire.Type
	tagLen int
	valLen int
	val    []byte
}

func (f wireField) totalLen() int {
	return f.tagLen + f.valLen
}

func consumeWireField(b []byte) (wireField, []byte, error) {
	num, typ, tagLen := protowire.ConsumeTag(b)
	if tagLen < 0 {
		return wireField{}, nil, protowire.ParseError(tagLen)
	}

	valLen := protowire.ConsumeFieldValue(num, typ, b[tagLen:])
	if valLen < 0 {
		return wireField{}, nil, protowire.ParseError(valLen)
	}

	end := tagLen + valLen
	f := wireField{
		num:    num,
		typ:    typ,
		tagLen: tagLen,
		valLen: valLen,
		val:    b[tagLen:end:end],
	}
	return f, b[end:], nil
}

func consumeLengthDelimitedBody(val []byte) (lenPrefixLen int, body []byte, err error) {
	body, n := protowire.ConsumeBytes(val)
	if n < 0 {
		return 0, nil, protowire.ParseError(n)
	}
	if n != len(val) {
		return 0, nil, fmt.Errorf("length-delimited field boundary mismatch: consumed %d of %d bytes", n, len(val))
	}
	lenPrefixLen = n - len(body)
	return lenPrefixLen, body[:len(body):len(body)], nil
}

func publishControlSize(f wireField) (int, error) {
	if f.typ != protowire.BytesType {
		return 0, fmt.Errorf("invalid wire type for RPC publish field %d: got %d, want %d", f.num, f.typ, protowire.BytesType)
	}
	outerLenPrefixLen, body, err := consumeLengthDelimitedBody(f.val)
	if err != nil {
		return 0, err
	}

	// Count outer publish framing (tag + length prefix).
	overhead := f.tagLen + outerLenPrefixLen

	// Scan the bounded Message body, charging every field except the encoded
	// value of the effective (last) Message.data field.
	hasData := false
	pendingDataValLen := 0

	for len(body) > 0 {
		var inner wireField
		inner, body, err = consumeWireField(body)
		if err != nil {
			return 0, err
		}

		if inner.num == msgDataFieldNumber {
			if inner.typ != protowire.BytesType {
				return 0, fmt.Errorf("invalid wire type for Message data field %d: got %d, want %d", inner.num, inner.typ, protowire.BytesType)
			}
			overhead += inner.tagLen
			if hasData {
				overhead += pendingDataValLen
			}
			hasData = true
			pendingDataValLen = inner.valLen
			continue
		}

		overhead += inner.totalLen()
	}

	return overhead, nil
}
