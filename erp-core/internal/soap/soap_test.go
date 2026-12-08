package soap

import "testing"

func TestFindVbeln_NestedAnyNamespace(t *testing.T) {
	vbeln, found, malformed := findVbeln([]byte(`<Req><Vbeln>451000000</Vbeln></Req>`))
	if malformed || !found || vbeln != "451000000" {
		t.Fatalf("got vbeln=%q found=%v malformed=%v", vbeln, found, malformed)
	}

	// Lenient scan: found regardless of nesting depth or namespace.
	vbeln, found, malformed = findVbeln([]byte(`<a:Envelope xmlns:a="urn:x"><a:Body><ns1:Vbeln xmlns:ns1="urn:y">99</ns1:Vbeln></a:Body></a:Envelope>`))
	if malformed || !found || vbeln != "99" {
		t.Fatalf("got vbeln=%q found=%v malformed=%v", vbeln, found, malformed)
	}
}

func TestFindVbeln_Missing(t *testing.T) {
	_, found, malformed := findVbeln([]byte(`<Req><Other>x</Other></Req>`))
	if malformed || found {
		t.Fatalf("expected found=false malformed=false, got found=%v malformed=%v", found, malformed)
	}
}

func TestFindVbeln_Malformed(t *testing.T) {
	_, found, malformed := findVbeln([]byte(`not xml at all <<<`))
	if found || !malformed {
		t.Fatalf("expected malformed=true found=false, got found=%v malformed=%v", found, malformed)
	}
}
