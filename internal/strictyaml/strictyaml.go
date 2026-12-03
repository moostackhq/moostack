// Package strictyaml decodes YAML strictly: one document, with no field
// that the value decoded into doesn't have.
package strictyaml

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"gopkg.in/yaml.v3"
)

func Unmarshal(data []byte, v any) error {
	return Decoding(func() error { return unmarshal(data, v) })
}

func Decoding(decode func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("yaml: %v", r)
		}
	}()
	return decode()
}

func unmarshal(data []byte, v any) error {
	empty, err := decodeOne(data, v, true)
	if err == nil && empty {
		return errors.New("the file is empty")
	}
	return err
}

// Fields decodes data, which must be a single YAML document or empty,
// into v, and takes fields that v doesn't have.
func Fields(data []byte, v any) error {
	return Decoding(func() error {
		_, err := decodeOne(data, v, false)
		return err
	})
}

func decodeOne(data []byte, v any, known bool) (empty bool, err error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(known)
	if err := dec.Decode(v); errors.Is(err, io.EOF) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	var more yaml.Node
	if err := dec.Decode(&more); !errors.Is(err, io.EOF) {
		return false, errors.New("more than one YAML document")
	}
	return false, nil
}
