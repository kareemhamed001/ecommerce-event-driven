package gateway

import (
	"context"
	"math/rand"

	paymentdomain "github.com/kareemhamed001/ecommerce-event-driven/services/payment-service/internal/domain/payment"
)

type RandomGateway struct{}

func NewRandomGateway() *RandomGateway {
	return &RandomGateway{}
}

func (g *RandomGateway) Authorize(_ context.Context, _ string, _ string, _ float64) (paymentdomain.AuthorizationDecision, error) {
	if rand.Intn(100) < 10 {
		return paymentdomain.AuthorizationDecision{Status: paymentdomain.StatusFailed, Reason: "card declined"}, nil
	}
	return paymentdomain.AuthorizationDecision{Status: paymentdomain.StatusSuccess}, nil
}
