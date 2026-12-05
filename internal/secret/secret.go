// Package secret reads a credential file that may be encrypted at rest.
//
// An encrypted file starts with the magic line and holds a JSON envelope with a
// PBKDF2 salt, an AES-GCM nonce and the sealed key. A plain file is read as it
// is, so an existing deployment keeps working while the file is replaced.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// Magic marks an encrypted file. Anything else is treated as a plain key.
// The name is retained so existing sealed files keep opening.
const Magic = "trinity-key-v1"

const (
	saltLen    = 16
	iterations = 210_000
	keyLen     = 32
)

var ErrPassphrase = errors.New("secret: wrong passphrase or damaged file")

type envelope struct {
	Salt  string `json:"salt"`
	Nonce string `json:"nonce"`
	Data  string `json:"data"`
}

// Encrypted reports whether b holds an encrypted key.
func Encrypted(b []byte) bool {
	return strings.HasPrefix(string(b), Magic+"\n")
}

// Encrypt seals key under passphrase.
func Encrypt(key, passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, errors.New("secret: empty passphrase")
	}
	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(pbkdf2([]byte(passphrase), salt))
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	sealed := gcm.Seal(nil, nonce, []byte(key), nil)

	body, err := json.Marshal(envelope{
		Salt:  base64.StdEncoding.EncodeToString(salt),
		Nonce: base64.StdEncoding.EncodeToString(nonce),
		Data:  base64.StdEncoding.EncodeToString(sealed),
	})
	if err != nil {
		return nil, err
	}
	return append([]byte(Magic+"\n"), body...), nil
}

// Decrypt opens a file made by Encrypt.
func Decrypt(b []byte, passphrase string) (string, error) {
	if !Encrypted(b) {
		return "", errors.New("secret: not an encrypted key file")
	}
	var env envelope
	if err := json.Unmarshal(b[len(Magic)+1:], &env); err != nil {
		return "", fmt.Errorf("secret: %w", err)
	}
	salt, err := base64.StdEncoding.DecodeString(env.Salt)
	if err != nil {
		return "", fmt.Errorf("secret: %w", err)
	}
	nonce, err := base64.StdEncoding.DecodeString(env.Nonce)
	if err != nil {
		return "", fmt.Errorf("secret: %w", err)
	}
	data, err := base64.StdEncoding.DecodeString(env.Data)
	if err != nil {
		return "", fmt.Errorf("secret: %w", err)
	}

	block, err := aes.NewCipher(pbkdf2([]byte(passphrase), salt))
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	plain, err := gcm.Open(nil, nonce, data, nil)
	if err != nil {
		return "", ErrPassphrase
	}
	return string(plain), nil
}

// pbkdf2 derives a 32-byte key with HMAC-SHA256, one block.
func pbkdf2(password, salt []byte) []byte {
	mac := hmac.New(sha256.New, password)
	mac.Write(salt)
	var block [4]byte
	binary.BigEndian.PutUint32(block[:], 1)
	mac.Write(block[:])
	u := mac.Sum(nil)

	out := make([]byte, len(u))
	copy(out, u)
	for i := 1; i < iterations; i++ {
		mac.Reset()
		mac.Write(u)
		u = mac.Sum(u[:0])
		subtle.XORBytes(out, out, u)
	}
	return out[:keyLen]
}
