package kafka

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/claudioed/network-inventory-planning/internal/application/errdesc"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/network-inventory-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/network-inventory-planning/internal/application/usecases"
	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

// Error texts from decoding, validation and Postgres quote the message
// payload. Logs, spans and the x-dlq-error header carry the descriptions
// below instead.

// quotingSentinels are failure classes whose wrapping text quotes payload
// values: only the class itself is reported.
var quotingSentinels = []error{
	cloudevents.ErrNotCloudEvent,
	transfer.ErrUnknownRejectionReason,
	transfer.ErrReplyRefused,
	transfer.ErrReplyLineMismatch,
	transfer.ErrFactRefused,
	transfer.ErrTransferNotFound,
	usecases.ErrInvalidPackLevelEvent,
}

// describeErr is err's text without payload values ("" for a nil error).
func describeErr(err error) string {
	if err == nil {
		return ""
	}
	for _, sentinel := range quotingSentinels {
		if errors.Is(err, sentinel) {
			return sentinel.Error()
		}
	}
	var parseErr *time.ParseError
	if errors.As(err, &parseErr) {
		return "timestamp is not RFC3339"
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "postgres error (SQLSTATE " + sanitizeLog(pgErr.Code) + ")"
	}
	return sanitizeLog(errdesc.Safe(err))
}

// dataError describes why data does not decode into dst's type, naming only
// the field, type and offset. The CloudEvents SDK's own DataAs error quotes
// the whole payload, so it is never wrapped.
func dataError(data []byte, dst any) error {
	err := json.Unmarshal(data, reflect.New(reflect.TypeOf(dst).Elem()).Interface())
	var typeErr *json.UnmarshalTypeError
	var syntaxErr *json.SyntaxError
	switch {
	case errors.As(err, &typeErr):
		return fmt.Errorf("data field %q is not of type %s (offset %d)", typeErr.Field, typeErr.Type, typeErr.Offset)
	case errors.As(err, &syntaxErr):
		return fmt.Errorf("data is not valid JSON (offset %d)", syntaxErr.Offset)
	default:
		return errors.New("data could not be decoded")
	}
}
