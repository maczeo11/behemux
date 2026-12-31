package config

import "testing"

func TestProductionMediaConfiguration(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"public HTTP":         func(c *Config) { c.S3.PublicEndpoint = "http://storage.example" },
		"internal HTTP":       func(c *Config) { c.S3.Endpoint = "http://storage.example" },
		"public API listener": func(c *Config) { c.Host = "0.0.0.0" },
		"missing master":      func(c *Config) { c.HLSMasterHex = "" },
		"short master":        func(c *Config) { c.HLSMasterHex = "abcd" },
		"reused secret":       func(c *Config) { c.JWT.AccessSecret = c.HLSMasterHex },
	} {
		t.Run(name, func(t *testing.T) {
			c := validConfig("production")
			change(&c)
			if c.Validate() == nil {
				t.Fatal("insecure configuration accepted")
			}
		})
	}
}
