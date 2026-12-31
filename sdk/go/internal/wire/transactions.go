package wire

// MaxTxnNameLen is how many bytes the id of a transaction can have, and the
// name of a group of producers that answer for each other's transactions.
const MaxTxnNameLen = 256

// What a producer answers if the broker asks what became of a transaction
// (TxnCheckResultBody.Decision).
const (
	TxnDecisionCommit   = 0
	TxnDecisionRollback = 1
	TxnDecisionUnknown  = 2
)

// TxnPrepareBody is a message that waits for the end of a transaction (tag 44):
// the id of the transaction and the stream, then the verbatim PubBody bytes as
// the remainder after the declared block.
type TxnPrepareBody struct {
	TxnID    []byte
	StreamID []byte
	PubBody  []byte
}

// AppendTxnPrepare encodes a TxnPrepare body onto dst.
func AppendTxnPrepare(dst []byte, b *TxnPrepareBody) ([]byte, error) {
	dst, err := appendBlock(dst, nil, b.TxnID, b.StreamID)
	if err != nil {
		return dst, err
	}
	return append(dst, b.PubBody...), nil
}

// DecodeTxnPrepare decodes a TxnPrepare body.
func DecodeTxnPrepare(body []byte) (*TxnPrepareBody, error) {
	fr, rest, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	txnID, err := readTxnName(fr)
	if err != nil {
		return nil, err
	}
	streamID, err := readCapped(fr)
	if err != nil {
		return nil, err
	}
	return &TxnPrepareBody{TxnID: txnID, StreamID: streamID, PubBody: rest}, nil
}

// AppendTxnName encodes a body that has only a name onto dst. For TxnCommit,
// TxnRollback and TxnCheck (tags 45 to 47) that is the id of a transaction, and
// for TxnListen (tag 49) a group of producers.
func AppendTxnName(dst []byte, name []byte) ([]byte, error) {
	return appendBlock(dst, nil, name)
}

// DecodeTxnName decodes what AppendTxnName has encoded.
func DecodeTxnName(body []byte) ([]byte, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	return readTxnName(fr)
}

// TxnCheckResultBody is a producer's answer to a TxnCheck (tag 48).
type TxnCheckResultBody struct {
	TxnID []byte
	// Decision is TxnDecisionCommit, TxnDecisionRollback or TxnDecisionUnknown.
	Decision byte
}

// AppendTxnCheckResult encodes a TxnCheckResult body onto dst.
func AppendTxnCheckResult(dst []byte, b *TxnCheckResultBody) ([]byte, error) {
	return appendBlock(dst, []byte{b.Decision}, b.TxnID)
}

// DecodeTxnCheckResult decodes a TxnCheckResult body.
func DecodeTxnCheckResult(body []byte) (*TxnCheckResultBody, error) {
	fr, _, err := readBlock(body)
	if err != nil {
		return nil, err
	}
	txnID, err := readTxnName(fr)
	if err != nil {
		return nil, err
	}
	decision, err := fr.u8()
	if err != nil {
		return nil, err
	}
	return &TxnCheckResultBody{TxnID: txnID, Decision: decision}, nil
}

// readTxnName reads a u16-length-prefixed field enforcing MaxTxnNameLen.
func readTxnName(r *reader) ([]byte, error) {
	n, err := r.u16()
	if err != nil {
		return nil, err
	}
	if int(n) > MaxTxnNameLen {
		return nil, ErrBadLength
	}
	return r.take(int(n))
}
