package llm

import "testing"

func TestProviderName(t *testing.T) {
	for url, want := range map[string]string{
		"http://localhost:11434/v1":               "ollama",
		"https://api.openai.com/v1":               "openai",
		"https://acme.openai.azure.com/openai/v1": "azure.ai.openai",
		"https://api.groq.com/openai/v1":          "groq",
		"http://localhost:8000/v1":                "openai",
	} {
		if got := ProviderName(url); got != want {
			t.Errorf("ProviderName(%q) = %q, want %q", url, got, want)
		}
	}
	if host, port := Endpoint("https://api.openai.com/v1"); host != "api.openai.com" || port != 443 {
		t.Errorf("Endpoint = %s:%d", host, port)
	}
}
