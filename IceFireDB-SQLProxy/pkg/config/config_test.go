package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// TestInitConfigRequiresServerAddr is the guard for the footgun where a config without
// server.addr made net.Listen bind every interface on a random port: the process looked
// healthy and no client could ever reach it.
func TestInitConfigRequiresServerAddr(t *testing.T) {
	path := writeConfig(t, "server:\n  idleTimeout: 60\ndebug:\n  enable: true\n")
	err := InitConfig(path)
	if err == nil {
		t.Fatal("config without server.addr was accepted")
	}
	if !strings.Contains(err.Error(), "server.addr") {
		t.Fatalf("error does not name the missing field: %v", err)
	}
}

func TestInitConfigLoadsServerAddr(t *testing.T) {
	path := writeConfig(t, `server:
  addr: "127.0.0.1:33306"
  idleTimeout: 60
  writeTimeout: 30
debug:
  enable: true
  port: 17878
userlist:
  - user: app
    password: secret
  - user: report
    password: report
    role: readonly
p2p:
  enable: true
  authToken: tok
  disablePublicDiscovery: true
`)
	if err := InitConfig(path); err != nil {
		t.Fatalf("InitConfig: %v", err)
	}
	cfg := Get()
	if cfg.Server.Addr != "127.0.0.1:33306" || cfg.Server.IdleTimeout != 60 || cfg.Server.WriteTimeout != 30 {
		t.Fatalf("server = %+v", cfg.Server)
	}
	if !cfg.Debug.Enable || cfg.Debug.Port != 17878 {
		t.Fatalf("debug = %+v", cfg.Debug)
	}
	if len(cfg.UserList) != 2 || cfg.UserList[1].Role != "readonly" {
		t.Fatalf("userlist = %+v", cfg.UserList)
	}
	if !cfg.P2P.Enable || cfg.P2P.AuthToken != "tok" || !cfg.P2P.DisablePublicDiscovery {
		t.Fatalf("p2p = %+v", cfg.P2P)
	}
}
