package dns

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"

	mdns "github.com/miekg/dns"
)

// TXT JSON values contain literal bytes, whereas miekg/dns struct fields use
// presentation escapes. Check the actual RDATA, including chunk boundaries.
func TestTXTArbitraryTextWireBytes(t *testing.T) {
	for _, value := range []string{`literal\123 and trailing\`, `C:\directory\file "quoted"`, "nul\x00and\nnewline", strings.Repeat(`\`, 700), strings.Repeat("a", 254) + "主机"} {
		data, err := json.Marshal(map[string]any{"values": []string{value}})
		if err != nil {
			t.Fatal(err)
		}
		rrs, err := parseRecords("txt.turntf.", "TXT", data, "turntf.", 60)
		if err != nil {
			t.Fatal(err)
		}
		message := &mdns.Msg{Answer: rrs}
		wire, err := message.Pack()
		if err != nil {
			t.Fatal(err)
		}
		_, offset, err := mdns.UnpackDomainName(wire, 12)
		if err != nil {
			t.Fatal(err)
		}
		rdlen := int(binary.BigEndian.Uint16(wire[offset+8 : offset+10]))
		rdata := wire[offset+10 : offset+10+rdlen]
		var restored bytes.Buffer
		for len(rdata) > 0 {
			length := int(rdata[0])
			if len(rdata) < length+1 {
				t.Fatal("invalid TXT character string")
			}
			restored.Write(rdata[1 : length+1])
			rdata = rdata[length+1:]
		}
		if !bytes.Equal(restored.Bytes(), []byte(value)) {
			t.Fatalf("wire changed TXT: got %q, want %q", restored.Bytes(), value)
		}
	}
}
