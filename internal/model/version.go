package model

import "strings"

const (
	maxVersionLen  = 128
	maxImageRefLen = 512
)

func IsValidVersion(s string) bool {
	if s == "" || len(s) > maxVersionLen {
		return false
	}
	if strings.Contains(s, "..") {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 {
			if !isAlphaNum {
				return false
			}
			continue
		}
		if !isAlphaNum && c != '.' && c != '-' && c != '_' && c != '+' {
			return false
		}
	}
	return true
}

func IsOCITag(s string) bool {
	if !IsValidVersion(s) {
		return false
	}
	return !strings.ContainsRune(s, '+')
}

func IsSafeImageRef(ref string) bool {
	if ref == "" || len(ref) > maxImageRefLen {
		return false
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if c < 0x21 || c > 0x7e {
			return false
		}
		switch c {
		case '\'', '"', '\\', '?', '#', '[', ']', '{', '}', '*', '&', ',', '`', ';', '|', '$', '<', '>':
			return false
		}
	}
	return true
}
