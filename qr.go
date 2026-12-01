package main

import (
	"fmt"
	"io"

	qrcode "github.com/skip2/go-qrcode"
)

// printQR draws a scannable QR code with half-block characters (two modules
// per character row), dark modules on a light background.
func printQR(w io.Writer, text string) {
	q, err := qrcode.New(text, qrcode.Medium)
	if err != nil {
		return
	}
	q.DisableBorder = true
	bm := q.Bitmap()
	n := len(bm)
	const quiet = 2
	dark := func(r, c int) bool {
		r, c = r-quiet, c-quiet
		return r >= 0 && c >= 0 && r < n && c < n && bm[r][c]
	}
	size := n + 2*quiet
	for r := 0; r < size; r += 2 {
		fmt.Fprint(w, "  \033[30;47m")
		for c := 0; c < size; c++ {
			top, bot := dark(r, c), dark(r+1, c)
			switch {
			case top && bot:
				fmt.Fprint(w, "█")
			case top:
				fmt.Fprint(w, "▀")
			case bot:
				fmt.Fprint(w, "▄")
			default:
				fmt.Fprint(w, " ")
			}
		}
		fmt.Fprint(w, "\033[0m\n")
	}
	fmt.Fprintln(w)
}
