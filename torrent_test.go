package main

import (
	"crypto/sha1"
	"encoding/hex"
	"testing"
)

func bencodeString(s string) string {
	return itoaLen(len(s)) + ":" + s
}
func itoaLen(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func TestParseTorrentValid(t *testing.T) {
	pieces := make([]byte, 40)
	for i := range pieces {
		pieces[i] = byte(i)
	}
	info := "d4:name4:test6:lengthi1024e6:pieces" + bencodeString(string(pieces)) + "e"
	root := "d4:info" + info + "3:foo3:bare"
	got, err := parseTorrent([]byte(root))
	if err != nil {
		t.Fatalf("parseTorrent: %v", err)
	}
	wantInfo := sha1.Sum([]byte(info))
	if got.InfoHash != hex.EncodeToString(wantInfo[:]) {
		t.Fatalf("infohash = %s, want %s", got.InfoHash, hex.EncodeToString(wantInfo[:]))
	}
	wantPieces := sha1.Sum(pieces)
	if got.PiecesHash != hex.EncodeToString(wantPieces[:]) {
		t.Fatalf("pieceshash = %s, want %s", got.PiecesHash, hex.EncodeToString(wantPieces[:]))
	}
	if got.Name != "test" || got.Length != 1024 {
		t.Fatalf("name/length = %q/%d", got.Name, got.Length)
	}
}

func TestParseTorrentBadPieces(t *testing.T) {
	info := "d4:name4:test6:pieces5:abcdee"
	root := "d4:info" + info + "e"
	if _, err := parseTorrent([]byte(root)); err == nil {
		t.Fatal("expected error for non-multiple-of-20 pieces")
	}
}

func TestBdecodeOverflow(t *testing.T) {
	// 超长长度声明不得 panic，应返回错误
	bad := "d4:info999999999999999999999999999999:"
	if _, err := parseTorrent([]byte("d4:info" + bad + "e")); err == nil {
		t.Fatal("expected error on overflow")
	}
}
