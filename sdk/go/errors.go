package ironbus

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrClosed reports an operation on a closed (or terminally broken) client.
var ErrClosed = errors.New("ironbus: client is closed")

// ErrOldBroker reports that the broker does not know something that this client
// was asked for, for example SubscribeOptions.OnlyNew. It would ignore the wish,
// so the client has not sent the request.
var ErrOldBroker = errors.New("ironbus: this broker is too old")

// ErrUnverified reports a Config whose TLS settings would accept any
// certificate, and so also that of somebody between the client and the broker.
// Put the broker's certificate, or the one of its CA, into RootCAs instead.
var ErrUnverified = errors.New("ironbus: InsecureSkipVerify needs VerifyConnection or VerifyPeerCertificate; to trust a certificate, put it into RootCAs")

// ErrNoClientCertificate reports a Config with the credential ClientCertificate,
// but without a certificate in its TLS settings.
var ErrNoClientCertificate = errors.New("ironbus: the credential ClientCertificate needs a certificate in Config.TLS")

// Stable machine-readable server rejection code tokens (the frozen ErrorCode
// spellings the broker tags an Err reply with). A ServerError's Code is one of
// these, or empty for an uncoded (legacy-shape) rejection or a token this SDK
// build predates.
const (
	ErrCodeAtCapacity              = "ERR_AT_CAPACITY"
	ErrCodeOverloaded              = "ERR_OVERLOADED"
	ErrCodeStorage                 = "ERR_STORAGE"
	ErrCodeProducerFenced          = "ERR_PRODUCER_FENCED"
	ErrCodeOutOfOrderSequence      = "ERR_OUT_OF_ORDER_SEQUENCE"
	ErrCodeCumulativeAckNotAllowed = "ERR_CUMULATIVE_ACK_NOT_ALLOWED"
	ErrCodeCumulativeAckOutOfRange = "ERR_CUMULATIVE_ACK_OUT_OF_RANGE"
	ErrCodeOffsetOutOfRange        = "ERR_OFFSET_OUT_OF_RANGE"
	ErrCodeBroadcastGroupBusy      = "ERR_BROADCAST_GROUP_BUSY"
	ErrCodeBroadcastGroupNotNamed  = "ERR_BROADCAST_GROUP_NOT_NAMED"
	ErrCodeEphemeralGroupConflict  = "ERR_EPHEMERAL_GROUP_CONFLICT"
	ErrCodeTooManyGroups           = "ERR_TOO_MANY_GROUPS"
	ErrCodeTooManyStreams          = "ERR_TOO_MANY_STREAMS"
	ErrCodeInvalidGroupName        = "ERR_INVALID_GROUP_NAME"
	ErrCodeInvalidStreamName       = "ERR_INVALID_STREAM_NAME"
	ErrCodeUnknownStream           = "ERR_UNKNOWN_STREAM"
	ErrCodeUnsupportedSubscription = "ERR_UNSUPPORTED_SUBSCRIPTION"
	ErrCodeInvalidSubject          = "ERR_INVALID_SUBJECT"
	ErrCodeBindRejected            = "ERR_BIND_REJECTED"
	ErrCodeBindingTableFull        = "ERR_BINDING_TABLE_FULL"
	ErrCodeNoStreamForSubject      = "ERR_NO_STREAM_FOR_SUBJECT"
	ErrCodeAmbiguousSubject        = "ERR_AMBIGUOUS_SUBJECT"
	ErrCodeSubjectNotBound         = "ERR_SUBJECT_NOT_BOUND"
	ErrCodeGenerationExhausted     = "ERR_GENERATION_EXHAUSTED"
	ErrCodeMissingRecord           = "ERR_MISSING_RECORD"
	ErrCodeZeroMaxInFlight         = "ERR_ZERO_MAX_IN_FLIGHT"
	ErrCodeTxn                     = "ERR_TXN"
	ErrCodeTxnCheckUnauthorized    = "ERR_TXN_CHECK_UNAUTHORIZED"
	ErrCodeDelayTooLong            = "ERR_DELAY_TOO_LONG"
	ErrCodeInvalidDelayHeader      = "ERR_INVALID_DELAY_HEADER"
	ErrCodeImportNotGranted        = "ERR_IMPORT_NOT_GRANTED"
	ErrCodeCannotRemoveNode        = "ERR_CANNOT_REMOVE_NODE"
	// The tenant of the user is at one of its limits. The first one closes the
	// connection.
	ErrCodeTenantMaxConnections  = "ERR_TENANT_MAX_CONNECTIONS"
	ErrCodeTenantMaxStreams      = "ERR_TENANT_MAX_STREAMS"
	ErrCodeTenantMaxStorageBytes = "ERR_TENANT_MAX_STORAGE_BYTES"
	ErrCodeTenantMaxBindings     = "ERR_TENANT_MAX_BINDINGS"
	ErrCodeTenantMaxTransactions = "ERR_TENANT_MAX_TRANSACTIONS"
)

// ServerError is a typed broker rejection decoded from an Err (tag 12) frame:
// the optional stable machine-readable Code the broker tagged (branch on it
// for retry-vs-fail decisions instead of matching prose) plus the free-form
// human Message for display.
type ServerError struct {
	// Code is the stable token (for example ErrCodeAtCapacity), or empty for
	// an uncoded rejection.
	Code string
	// Message is the human-readable rejection text.
	Message string
}

func (e *ServerError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("ironbus: server error %s: %s", e.Code, e.Message)
	}
	return "ironbus: server error: " + e.Message
}

// ExpectedNumber returns the number that the broker expects next from a
// producer. It says so if it has refused a message with a number, because the
// one before it is missing (ErrCodeOutOfOrderSequence). 0 means that it knows
// nothing of the producer. For any other error, the second result is false.
//
// If a power failure can have taken messages in front of the last one, it is the
// number of the first of these. A producer that goes on there has all its
// messages in the stream, and maybe a few of them twice.
func (e *ServerError) ExpectedNumber() (uint64, bool) {
	if e.Code != ErrCodeOutOfOrderSequence {
		return 0, false
	}
	number, err := strconv.ParseUint(e.Message[strings.LastIndexByte(e.Message, ' ')+1:], 10, 64)
	return number, err == nil
}

// NotLeaderError means that this node of a cluster does not lead it. Only the one
// that does takes requests. LeaderHint is the address of that one, or empty if
// there is none at the moment, or if this node does not know the address.
// Connect goes on to the leader by itself, so it only returns this if it has not
// found one for a while.
type NotLeaderError struct {
	LeaderHint string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderHint == "" {
		return "ironbus: this node does not lead its cluster, and does not know the address of one that does"
	}
	return "ironbus: this node does not lead its cluster, the one at " + e.LeaderHint + " does"
}

// UnknownFrameError is the TERMINAL error for a frame tag this client does not
// recognize. Per the frozen-wire contract an unrecognized server tag is
// treated as suspicious and ends the connection; it is never skipped.
type UnknownFrameError struct {
	Tag byte
}

func (e *UnknownFrameError) Error() string {
	return fmt.Sprintf("ironbus: unknown frame tag %d (terminal)", e.Tag)
}

// UnexpectedFrameError reports a known frame type that was not a valid reply
// to the request in flight (a request/response FIFO violation). It is terminal
// for the connection.
type UnexpectedFrameError struct {
	Tag byte
}

func (e *UnexpectedFrameError) Error() string {
	return fmt.Sprintf("ironbus: unexpected reply frame tag %d", e.Tag)
}

// InvalidAckLevelError reports a produce ack level outside the frozen 0/1/2
// spectrum. The wire carries the level in a 2-bit field, so an unknown level is
// rejected up front rather than silently encoded as a different level.
type InvalidAckLevelError struct {
	Level uint8
}

func (e *InvalidAckLevelError) Error() string {
	return fmt.Sprintf("ironbus: invalid produce ack level %d (valid levels: 0, 1, 2)", e.Level)
}

// BadResponseError reports a reply frame of the expected type whose body had a
// malformed shape for the request.
type BadResponseError struct {
	Reason string
}

func (e *BadResponseError) Error() string {
	return "ironbus: bad response: " + e.Reason
}
