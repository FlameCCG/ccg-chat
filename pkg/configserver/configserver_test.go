package configserver

import (
	"errors"
	"testing"
)

type fakeConfigServer struct {
	closeErr error
	closed   bool
	data     []byte
}

func (f *fakeConfigServer) Build() error {
	return nil
}

func (f *fakeConfigServer) Close() error {
	f.closed = true
	return f.closeErr
}

func (f *fakeConfigServer) FromJsonBytes() ([]byte, error) {
	return f.data, nil
}

func TestConfigServerClose(t *testing.T) {
	sentinel := errors.New("close failed")
	tests := []struct {
		name      string
		backend   *fakeConfigServer
		wantErr   error
		wantClose bool
	}{
		{
			name: "local configuration has nothing to close",
		},
		{
			name:      "remote configuration closes backend",
			backend:   &fakeConfigServer{},
			wantClose: true,
		},
		{
			name:      "remote close error is returned",
			backend:   &fakeConfigServer{closeErr: sentinel},
			wantErr:   sentinel,
			wantClose: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var backend ConfigServer
			if tt.backend != nil {
				backend = tt.backend
			}
			loader := NewConfigServer("config.yaml", backend)
			err := loader.Close()
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Close() error = %v, want %v", err, tt.wantErr)
			}
			if tt.backend != nil && tt.backend.closed != tt.wantClose {
				t.Fatalf("backend closed = %t, want %t", tt.backend.closed, tt.wantClose)
			}
		})
	}
}

func TestConfigServerRemoteLifecycle(t *testing.T) {
	backend := &fakeConfigServer{data: []byte(`{"Name":"chat"}`)}
	loader := NewConfigServer("", backend)

	var cfg struct {
		Name string
	}
	if err := loader.MustLoad(&cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Name != "chat" {
		t.Fatalf("Name = %q, want chat", cfg.Name)
	}
	if backend.closed {
		t.Fatal("backend closed before service shutdown")
	}

	if err := loader.Close(); err != nil {
		t.Fatal(err)
	}
	if !backend.closed {
		t.Fatal("backend was not closed")
	}
}

func TestSailCloseBeforeBuild(t *testing.T) {
	if err := NewSail(&Config{}).Close(); err != nil {
		t.Fatal(err)
	}
}
