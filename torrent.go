package main

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
)

// pieces-hash 辅种：种子文件 info 字典的 infohash 用于去重，
// pieces 字段（每 20 字节一个分片 SHA1）整体再做一次 SHA1 即站点查询用的 pieces hash。

type torInfo struct {
	InfoHash   string
	PiecesHash string
	Name       string
	Length     int64
}

func parseTorrent(data []byte) (*torInfo, error) {
	d := &bdecoder{b: data}
	root, err := d.value()
	if err != nil {
		return nil, err
	}
	if root.kind != 'd' {
		return nil, errors.New("种子根节点不是字典")
	}
	info, ok := root.dict["info"]
	if !ok || info.kind != 'd' {
		return nil, errors.New("种子缺少 info 字典")
	}
	infoRaw := data[info.start:info.end]
	sum := sha1.Sum(infoRaw)
	t := &torInfo{InfoHash: hex.EncodeToString(sum[:])}
	if n, ok := info.dict["name.utf-8"]; ok && n.kind == 's' {
		t.Name = string(n.s)
	} else if n, ok := info.dict["name"]; ok && n.kind == 's' {
		t.Name = string(n.s)
	}
	if l, ok := info.dict["length"]; ok && l.kind == 'i' {
		t.Length = l.i
	}
	p, ok := info.dict["pieces"]
	if !ok || p.kind != 's' || len(p.s) == 0 || len(p.s)%20 != 0 {
		return nil, errors.New("种子 pieces 字段缺失或长度异常")
	}
	ps := sha1.Sum(p.s)
	t.PiecesHash = hex.EncodeToString(ps[:])
	return t, nil
}

type bnode struct {
	kind  byte // d=dict l=list i=int s=string e=end
	i     int64
	s     []byte
	dict  map[string]*bnode
	list  []*bnode
	start int
	end   int
}

type bdecoder struct {
	b   []byte
	pos int
}

var errBencode = errors.New("bencode 数据损坏")

func (d *bdecoder) value() (*bnode, error) {
	if d.pos >= len(d.b) {
		return nil, errBencode
	}
	start := d.pos
	switch c := d.b[d.pos]; {
	case c == 'i':
		d.pos++
		neg := false
		if d.pos < len(d.b) && d.b[d.pos] == '-' {
			neg = true
			d.pos++
		}
		var n int64
		if d.pos >= len(d.b) {
			return nil, errBencode
		}
		for d.pos < len(d.b) && d.b[d.pos] != 'e' {
			if d.b[d.pos] < '0' || d.b[d.pos] > '9' {
				return nil, errBencode
			}
			digit := int64(d.b[d.pos] - '0')
			if n > (math.MaxInt64-digit)/10 {
				return nil, errors.New("bencode: 整数溢出")
			}
			n = n*10 + digit
			d.pos++
		}
		if d.pos >= len(d.b) {
			return nil, errBencode
		}
		d.pos++
		if neg {
			n = -n
		}
		return &bnode{kind: 'i', i: n, start: start, end: d.pos}, nil
	case c >= '0' && c <= '9':
		n := 0
		for d.pos < len(d.b) && d.b[d.pos] >= '0' && d.b[d.pos] <= '9' {
			digit := int(d.b[d.pos] - '0')
			if n > (math.MaxInt-digit)/10 {
				return nil, errors.New("bencode: 字符串长度溢出")
			}
			n = n*10 + digit
			d.pos++
		}
		if d.pos >= len(d.b) || d.b[d.pos] != ':' {
			return nil, errBencode
		}
		d.pos++
		if d.pos+n > len(d.b) {
			return nil, errBencode
		}
		nb := &bnode{kind: 's', s: d.b[d.pos : d.pos+n], start: start, end: d.pos + n}
		d.pos += n
		return nb, nil
	case c == 'l':
		d.pos++
		nb := &bnode{kind: 'l', start: start}
		for d.pos < len(d.b) && d.b[d.pos] != 'e' {
			v, err := d.value()
			if err != nil {
				return nil, err
			}
			nb.list = append(nb.list, v)
		}
		if d.pos >= len(d.b) {
			return nil, errBencode
		}
		d.pos++
		nb.end = d.pos
		return nb, nil
	case c == 'd':
		d.pos++
		nb := &bnode{kind: 'd', start: start, dict: map[string]*bnode{}}
		for d.pos < len(d.b) && d.b[d.pos] != 'e' {
			k, err := d.value()
			if err != nil || k.kind != 's' {
				return nil, errBencode
			}
			v, err := d.value()
			if err != nil {
				return nil, err
			}
			nb.dict[string(k.s)] = v
		}
		if d.pos >= len(d.b) {
			return nil, errBencode
		}
		d.pos++
		nb.end = d.pos
		return nb, nil
	default:
		return nil, fmt.Errorf("bencode: 未知标记 %q", c)
	}
}
