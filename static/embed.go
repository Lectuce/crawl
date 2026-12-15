package static

import "embed"

//go:embed devices.csv
var Devices []byte

//go:embed tls/cert.pem
var Cert []byte

//go:embed tls/key.pem
var Key []byte

// Statics is retained for compatibility and contains no files.
var Statics embed.FS

//go:embed html
var Html embed.FS
