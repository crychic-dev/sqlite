// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package shell

import (
	"math"
	"math/bits"
	"strconv"
	"strings"
)

// realText is the text SQLite gives a REAL, as CAST(x AS TEXT) and the
// sqlite3 shell show it: printf's "%!.17g", which keeps 17 digits unless
// fewer give the same number back, and always shows a decimal point.
func realText(r float64) string { return formatReal(r, 17, 17, true) }

// realValue is a REAL as SQL and JSON that read back as the same value,
// in as few digits as do, in the form of realText, and an infinity as
// 9e+999. The sqlite3 shell 3.54.1 writes 16 digits in .dump and the json
// and insert modes, which may read back as another value.
func realValue(r float64) string {
	switch {
	case math.IsInf(r, 1):
		return "9e+999"
	case math.IsInf(r, -1):
		return "-9e+999"
	case r == 0:
		return realText(r)
	}
	// No fewer digits than the shortest that read back, which Go finds,
	// and SQLite's own rounding to them: almost always the first try.
	short := strconv.FormatFloat(r, 'e', -1, 64)
	n := strings.IndexByte(short, 'e') - strings.Count(short[:strings.IndexByte(short, 'e')], ".")
	if r < 0 {
		n--
	}
	for ; n < 17; n++ {
		s := formatReal(r, n, 17, true)
		if f, err := strconv.ParseFloat(s, 64); err == nil && f == r {
			return s
		}
	}
	return realText(r)
}

// formatReal is SQLite's printf of r with %.<prec>g: with bang the "!"
// flag (a decimal point always). It writes an exponent where %.<layout>g
// would, so that fewer digits do not change the form. The digits are those of sqlite3FpDecode.
func formatReal(r float64, prec, layout int, bang bool) string {
	neg := math.Signbit(r)
	switch {
	case math.IsNaN(r):
		return "NaN"
	case math.IsInf(r, 0):
		if neg {
			return "-Inf"
		}
		return "Inf"
	case r == 0:
		// SQLite shows no sign on zero.
		if bang {
			return "0.0"
		}
		return "0"
	}
	if neg {
		r = -r
	}
	mx := 16
	if bang {
		mx = 20
	}
	digits, dp := fpDecode(r, prec, mx)

	var b strings.Builder
	if neg {
		b.WriteByte('-')
	}
	e10 := dp - 1
	if e10 < -4 || e10 > layout-1 {
		b.WriteByte(digits[0])
		if len(digits) > 1 {
			b.WriteByte('.')
			b.WriteString(digits[1:])
		} else if bang {
			b.WriteString(".0")
		}
		b.WriteByte('e')
		if e10 < 0 {
			b.WriteByte('-')
			e10 = -e10
		} else {
			b.WriteByte('+')
		}
		if e10 < 10 {
			b.WriteByte('0')
		}
		b.WriteString(strconv.Itoa(e10))
		return b.String()
	}
	switch {
	case dp <= 0:
		b.WriteString("0.")
		b.WriteString(strings.Repeat("0", -dp))
		b.WriteString(digits)
	case len(digits) <= dp:
		b.WriteString(digits)
		b.WriteString(strings.Repeat("0", dp-len(digits)))
		if bang {
			b.WriteString(".0")
		}
	default:
		b.WriteString(digits[:dp])
		b.WriteByte('.')
		b.WriteString(digits[dp:])
	}
	return b.String()
}

// fpDecode is sqlite3FpDecode of r > 0 for a precision iRound > 0 and at
// most mx digits: the significant digits, with no zero at the end, and the
// place of the decimal point, the number being 0.digits times 10^dp.
func fpDecode(r float64, iRound, mx int) (string, int) {
	z, dp := convert10(r, min(iRound+1, 18))
	n := len(z)
	if iRound < n || n > mx {
		iRound = min(iRound, mx)
		if iRound == 17 {
			iRound = shorter(r, z, dp, iRound)
		}
		z, dp = roundDigits(z, dp, iRound)
	}
	z = strings.TrimRight(z, "0")
	return z, dp
}

// convert10 is sqlite3Fp2Convert10: r as an integer of at least n digits
// times a power of ten, where the power comes from the binary exponent of
// r alone, so that the integer may have one digit more. It multiplies by
// SQLite's own table of powers of ten, and cuts the product as SQLite
// does, since the last digit of SQLite's text depends on it.
func convert10(r float64, n int) (string, int) {
	u := math.Float64bits(r)
	e := int(u >> 52 & 0x7ff)
	m := u & (1<<52 - 1)
	if e == 0 {
		nn := bits.LeadingZeros64(m)
		m <<= nn
		e = -1074 - nn
	} else {
		m = m<<11 | 1<<63
		e -= 1086
	}
	p := n - 1 - pow2to10(e+63)
	t, _ := powerOfTen(p)
	h, _ := bits.Mul64(m, t)
	var d uint64
	if n == 18 {
		h >>= -(e + pow10to2(p) + 2)
		d = (h + (h<<1)&2) >> 1
	} else {
		d = h >> -(e + pow10to2(p) + 1)
	}
	s := strconv.FormatUint(d, 10)
	return s, len(s) - p
}

// pow10to2 is floor(log2(10^x)) and pow2to10 floor(log10(2^y)), as SQLite
// computes them.
func pow10to2(x int) int { return x * 108853 >> 15 }
func pow2to10(y int) int { return y * 78913 >> 18 }

// powerOfTen is SQLite's powerOfTen: 10^p as the 96 bits of a number
// whose highest bit is set, the 64 high bits and the 32 low.
func powerOfTen(p int) (uint64, uint32) {
	var g, n int
	switch {
	case p == -1:
		return tenScale[13], tenScaleLo[13]
	case p < 0:
		g, n = p/27, p%27
		if n != 0 {
			g--
			n += 27
		}
	case p < 27:
		return tenBase[p], 0
	default:
		g, n = p/27, p%27
	}
	s, slo := tenScale[g+13], tenScaleLo[g+13]
	if n == 0 {
		return s, slo
	}
	x, lo := multiply160(s, slo, tenBase[n])
	if x&(1<<63) == 0 {
		x = x<<1 | uint64(lo>>31&1)
		lo = lo<<1 | 1
	}
	return x, lo
}

// multiply160 is the upper 96 bits of the 160-bit product of a<<32|aLo and
// b: the 64 high bits and the 32 below them.
func multiply160(a uint64, aLo uint32, b uint64) (uint64, uint32) {
	hi, lo := bits.Mul64(a, b)
	h2, _ := bits.Mul64(uint64(aLo), b)
	l2 := uint64(aLo) * b
	add := h2<<32 | l2>>32
	lo, c := bits.Add64(lo, add, 0)
	hi += c
	return hi, uint32(lo >> 32)
}

// SQLite's tables of powers of ten (powerOfTen in sqlite3.c): 10^0 to
// 10^26, 10^(27k) for k from -13 to 12, and the 32 bits below the latter.
var tenBase = [...]uint64{
	0x8000000000000000, 0xa000000000000000, 0xc800000000000000,
	0xfa00000000000000, 0x9c40000000000000, 0xc350000000000000,
	0xf424000000000000, 0x9896800000000000, 0xbebc200000000000,
	0xee6b280000000000, 0x9502f90000000000, 0xba43b74000000000,
	0xe8d4a51000000000, 0x9184e72a00000000, 0xb5e620f480000000,
	0xe35fa931a0000000, 0x8e1bc9bf04000000, 0xb1a2bc2ec5000000,
	0xde0b6b3a76400000, 0x8ac7230489e80000, 0xad78ebc5ac620000,
	0xd8d726b7177a8000, 0x878678326eac9000, 0xa968163f0a57b400,
	0xd3c21bcecceda100, 0x84595161401484a0, 0xa56fa5b99019a5c8,
}

var tenScale = [...]uint64{
	0x8049a4ac0c5811ae, 0xcf42894a5dce35ea, 0xa76c582338ed2621,
	0x873e4f75e2224e68, 0xda7f5bf590966848, 0xb080392cc4349dec,
	0x8e938662882af53e, 0xe65829b3046b0afa, 0xba121a4650e4ddeb,
	0x964e858c91ba2655, 0xf2d56790ab41c2a2, 0xc428d05aa4751e4c,
	0x9e74d1b791e07e48, 0xcccccccccccccccc, 0xcecb8f27f4200f3a,
	0xa70c3c40a64e6c51, 0x86f0ac99b4e8dafd, 0xda01ee641a708de9,
	0xb01ae745b101e9e4, 0x8e41ade9fbebc27d, 0xe5d3ef282a242e81,
	0xb9a74a0637ce2ee1, 0x95f83d0a1fb69cd9, 0xf24a01a73cf2dccf,
	0xc3b8358109e84f07, 0x9e19db92b4e31ba9,
}

var tenScaleLo = [...]uint32{
	0x205b896d, 0x52064cad, 0xaf2af2b8, 0x5a7744a7, 0xaf39a475, 0xbd8d794e,
	0x547eb47b, 0x0cb4a5a3, 0x92f34d62, 0x3a6a07f9, 0xfae27299, 0xaa97e14c,
	0x775ea265, 0xcccccccc, 0x00000000, 0x999090b6, 0x69a028bb, 0xe80e6f48,
	0x5ec05dd0, 0x14588f14, 0x8f1668c9, 0x6d953e2c, 0x4abdaf10, 0xbc633b39,
	0x0a862f81, 0x6c07a2c2,
}

// shorter is how many of the 18 or more digits z of r SQLite keeps for 17:
// fewer when its 16th and 15th digits are 9s, or its 14th to 16th are 0s
// (or r has no fraction among them), and the shorter number reads back as
// r.
func shorter(r float64, z string, dp, keep int) int {
	switch {
	case z[15] == '9' && z[14] == '9':
		jj := 14
		for jj > 0 && z[jj-1] == '9' {
			jj--
		}
		up, at := "1", dp+1
		if jj > 0 {
			up, at = roundDigits(z[:jj+1], dp, jj)
		}
		if back(r, up, at) {
			return jj + 1
		}
	case dp >= len(z) || z[15] == '0' && z[14] == '0' && z[13] == '0':
		jj := 13
		for z[jj-1] == '0' {
			jj--
		}
		if back(r, z[:jj], dp) {
			return jj + 1
		}
	}
	return keep
}

// back says the digits with the decimal point at dp read back as r.
func back(r float64, digits string, dp int) bool {
	v, err := strconv.ParseFloat("0."+digits+"e"+strconv.Itoa(dp), 64)
	return err == nil && v == r
}

// roundDigits rounds digits to n of them, half up, as SQLite does.
func roundDigits(digits string, dp, n int) (string, int) {
	if n >= len(digits) {
		return digits, dp
	}
	b := []byte(digits[:n])
	if digits[n] >= '5' {
		i := n - 1
		for ; i >= 0; i-- {
			if b[i] < '9' {
				b[i]++
				break
			}
			b[i] = '0'
		}
		if i < 0 {
			b = append([]byte{'1'}, b...)
			dp++
		}
	}
	return string(b), dp
}
