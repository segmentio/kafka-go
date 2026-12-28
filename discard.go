package kafka

import (
	"bufio"
	"fmt"
)

func discardN(r *bufio.Reader, sz int, n int) (int, error) {
	var err error
	if n <= sz {
		n, err = r.Discard(n)
	} else {
		want := n
		n, err = r.Discard(sz)
		if err == nil {
			err = fmt.Errorf("discarding %d bytes with only %d remaining in the response: %w", want, sz, errShortRead)
		}
	}
	return sz - n, err
}

func discardInt32(r *bufio.Reader, sz int) (int, error) {
	return discardN(r, sz, 4)
}

func discardString(r *bufio.Reader, sz int) (int, error) {
	return readStringWith(r, sz, func(r *bufio.Reader, sz int, n int) (int, error) {
		if n < 0 {
			return sz, nil
		}
		return discardN(r, sz, n)
	})
}

func discardBytes(r *bufio.Reader, sz int) (int, error) {
	return readBytesWith(r, sz, func(r *bufio.Reader, sz int, n int) (int, error) {
		if n < 0 {
			return sz, nil
		}
		return discardN(r, sz, n)
	})
}
