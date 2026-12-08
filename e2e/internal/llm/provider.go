package llm

import (
	"net/url"
	"strconv"
	"strings"
)

// Endpoint splits baseURL into server.address and server.port, applying the
// scheme's default port when none is given. It returns zero values for an
// unparsable URL.
func Endpoint(baseURL string) (host string, port int) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return "", 0
	}
	host = u.Hostname()
	if p, err := strconv.Atoi(u.Port()); err == nil {
		return host, p
	}
	switch u.Scheme {
	case "https":
		return host, 443
	case "http":
		return host, 80
	}
	return host, 0
}

// ProviderName infers gen_ai.provider.name from the endpoint. Values match
// the GenAI conventions' well-known list where one exists; Ollama's default
// port 11434 identifies a local Ollama. Anything unrecognised is reported as
// "openai" because that is the wire protocol in use; set LLM_PROVIDER to
// correct it for other OpenAI-compatible servers.
func ProviderName(baseURL string) string {
	host, port := Endpoint(baseURL)
	host = strings.ToLower(host)
	switch {
	case port == 11434 || strings.Contains(host, "ollama"):
		return "ollama"
	case strings.HasSuffix(host, ".openai.azure.com"):
		return "azure.ai.openai"
	case strings.HasSuffix(host, "openai.com"):
		return "openai"
	case strings.HasSuffix(host, "groq.com"):
		return "groq"
	case strings.HasSuffix(host, "mistral.ai"):
		return "mistral_ai"
	case strings.HasSuffix(host, "deepseek.com"):
		return "deepseek"
	case strings.HasSuffix(host, "x.ai"):
		return "x_ai"
	case strings.HasSuffix(host, "googleapis.com"):
		return "gcp.gemini"
	case strings.HasSuffix(host, "anthropic.com"):
		return "anthropic"
	}
	return "openai"
}
