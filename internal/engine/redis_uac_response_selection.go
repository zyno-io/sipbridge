package engine

import (
	"context"
	"errors"
	"io"
	"net"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/sip/portable"
	"github.com/redis/go-redis/v9"
	"sipbridge/internal/rediscore"
)

// A selection error may be returned only before the path has attempted any
// native transition. Later errors can carry publication or socket uncertainty.
type uacResponseSelectionError struct {
	error
	stage string
}

const uacResponseLookupStage = "transaction-lookup"

func (e *uacResponseSelectionError) Unwrap() error { return e.error }

func successfulInviteResponse(facts portable.MessageFacts) bool {
	return facts.CSeqMethod == sip.INVITE && facts.Status >= 200 && facts.Status < 300
}

func transientUACResponseSelectionFailure(err error) bool {
	return !ingressOutcomeUnknown(err) && (errors.Is(err, rediscore.ErrAuthority) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || redisCompletionUnavailable(err))
}

func redisCompletionUnavailable(err error) bool {
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.Is(err, redis.ErrClosed) || redis.IsLoadingError(err) ||
		redis.IsReadOnlyError(err) || redis.IsMasterDownError(err) || redis.IsTryAgainError(err)
}
