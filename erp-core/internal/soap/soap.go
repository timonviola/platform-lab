// Package soap implements one hand-rolled SOAP endpoint with no WSDL. It
// accepts loosely structured XML on POST /soap/OrderService and answers with
// a SOAP envelope carrying cryptic legacy status codes (S0000, E0815, E4711,
// E1337, W4711; table in README.md).
package soap

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
)

func writeEnvelope(w http.ResponseWriter, status int, bodyXML string) {
	w.Header().Set("Content-Type", "text/xml")
	w.WriteHeader(status)
	fmt.Fprintf(w, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"+
		"<SOAP-ENV:Envelope xmlns:SOAP-ENV=\"http://schemas.xmlsoap.org/soap/envelope/\">\n"+
		"  <SOAP-ENV:Body>\n"+
		"    %s\n"+
		"  </SOAP-ENV:Body>\n"+
		"</SOAP-ENV:Envelope>\n", bodyXML)
}

func writeFault(w http.ResponseWriter, status int, code, message string) {
	body := fmt.Sprintf("<SOAP-ENV:Fault>\n"+
		"      <faultcode>%s</faultcode>\n"+
		"      <faultstring>%s</faultstring>\n"+
		"      <detail><ns1:ErrorNumber xmlns:ns1=\"urn:paper-company:erp-core\">%s</ns1:ErrorNumber></detail>\n"+
		"    </SOAP-ENV:Fault>", code, message, code)
	writeEnvelope(w, status, body)
}

// findVbeln walks the XML token stream and returns the text content of the
// first <Vbeln> element found anywhere, regardless of nesting or namespace
// (lenient on purpose, as legacy SOAP stacks often are). malformed is true if
// the input isn't well-formed XML at all.
func findVbeln(raw []byte) (vbeln string, found bool, malformed bool) {
	dec := xml.NewDecoder(bytes.NewReader(raw))
	inVbeln := false
	sawAnyElement := false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", false, true
		}
		switch t := tok.(type) {
		case xml.StartElement:
			sawAnyElement = true
			if t.Name.Local == "Vbeln" {
				inVbeln = true
			}
		case xml.CharData:
			if inVbeln {
				text := string(bytes.TrimSpace(t))
				if text != "" {
					return text, true, false
				}
			}
		case xml.EndElement:
			if t.Name.Local == "Vbeln" {
				inVbeln = false
			}
		}
	}
	if !sawAnyElement {
		return "", false, true
	}
	return "", false, false
}

type orderRow struct {
	vbeln    string
	status   string
	material string
	quantity int
}

// Handler returns the POST /soap/OrderService handler.
func Handler(pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			writeFault(w, http.StatusBadRequest, "E0815", "Malformed XML / cannot parse envelope")
			return
		}

		vbeln, found, malformed := findVbeln(raw)
		if malformed {
			writeFault(w, http.StatusBadRequest, "E0815", "Malformed XML / cannot parse envelope")
			return
		}
		if !found {
			writeFault(w, http.StatusBadRequest, "E4711", "Missing required Vbeln order number")
			return
		}

		var o orderRow
		err = pool.QueryRow(r.Context(),
			`SELECT vbeln, status, material, quantity FROM orders WHERE vbeln = $1`, vbeln,
		).Scan(&o.vbeln, &o.status, &o.material, &o.quantity)
		if err != nil {
			writeFault(w, http.StatusNotFound, "E1337", fmt.Sprintf("Order referenced by Vbeln %s does not exist", vbeln))
			return
		}

		warning := ""
		if o.quantity > 10000 {
			warning = `<Warning code="W4711">Quantity suspiciously large</Warning>`
		}

		body := fmt.Sprintf("<ns1:OrderServiceResponse xmlns:ns1=\"urn:paper-company:erp-core\">\n"+
			"      <StatusCode>S0000</StatusCode>\n"+
			"      <Vbeln>%s</Vbeln>\n"+
			"      <Status>%s</Status>\n"+
			"      <Material>%s</Material>\n"+
			"      <Quantity>%d</Quantity>\n"+
			"      %s\n"+
			"    </ns1:OrderServiceResponse>", o.vbeln, o.status, o.material, o.quantity, warning)
		writeEnvelope(w, http.StatusOK, body)
	}
}
