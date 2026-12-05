// Command keytool seals a plain credential file with a passphrase.
//
//	TRINITY_KEY_PASSPHRASE=... go run ./cmd/keytool -in key.txt -out key.enc
//
// The node decrypts it at startup when the same variable is set.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/secret"
)

func main() {
	in := flag.String("in", "key.txt", "plain credential file")
	out := flag.String("out", "", "sealed output (default: <in>.enc)")
	flag.Parse()
	if *out == "" {
		*out = *in + ".enc"
	}

	pass := os.Getenv(config.PassphraseEnv)
	if pass == "" {
		log.Fatalf("%s is not set", config.PassphraseEnv)
	}
	key, err := config.ReadSecret(*in)
	if err != nil {
		log.Fatal(err)
	}
	blob, err := secret.Encrypt(key, pass)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(*out, blob, 0o600); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", *out, len(blob))
}
