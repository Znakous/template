package push

import (
	"strings"

	"google.golang.org/grpc/codes"
)

func grpcCodeName(code codes.Code) string {
	switch code {
	case codes.Unavailable:
		return "UNAVAILABLE"
	case codes.DeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case codes.ResourceExhausted:
		return "RESOURCE_EXHAUSTED"
	default:
		return strings.ToUpper(code.String())
	}
}
