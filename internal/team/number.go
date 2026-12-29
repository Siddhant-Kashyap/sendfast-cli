package team

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/Siddhant-Kashyap/sendfast-cli/internal/peer"
)

// The matching number lets people check that nobody sits between host and
// newcomer in the lobby, where the signaling server introduces them. Both
// sides derive it from the certificates of the encrypted link they really
// have, so with someone in the middle the numbers differ.
//
// Six digits alone could be forged by trying many certificates. So the
// newcomer first commits to a nonce, the host then picks its own, and only
// then is the newcomer's revealed: everything is fixed before the number is
// known, which leaves an attacker a single one-in-a-million guess.

func commitment(nonce []byte) []byte {
	h := sha256.Sum256(append([]byte("sendfast-team-commit|"), nonce...))
	return h[:]
}

// party is one side as it appears in the number.
type party struct {
	cert, id, name string
	nonce          []byte
}

func matchingNumber(host, newcomer party) string {
	h := sha256.New()
	h.Write([]byte("sendfast-team-number"))
	for _, p := range []party{host, newcomer} {
		for _, f := range []string{p.cert, p.id, p.name, string(p.nonce)} {
			var n [4]byte
			binary.BigEndian.PutUint32(n[:], uint32(len(f)))
			h.Write(n[:])
			h.Write([]byte(f))
		}
	}
	n := binary.BigEndian.Uint64(h.Sum(nil)) % 1_000_000
	return fmt.Sprintf("%03d %03d", n/1000, n%1000)
}

// certs returns the SHA-256 fingerprints of both ends of the link.
func certs(l *peer.Link) (local, remote string, err error) {
	d := l.PC.SCTP().Transport()
	params, err := d.GetLocalParameters()
	if err != nil {
		return "", "", err
	}
	for _, f := range params.Fingerprints {
		if strings.EqualFold(f.Algorithm, "sha-256") {
			local = strings.ToLower(strings.ReplaceAll(f.Value, ":", ""))
		}
	}
	der := d.GetRemoteCertificate()
	if local == "" || len(der) == 0 {
		return "", "", errors.New("the link has no certificates")
	}
	sum := sha256.Sum256(der)
	return local, hex.EncodeToString(sum[:]), nil
}
