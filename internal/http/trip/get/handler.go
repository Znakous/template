package get

import (
	"log/slog"
	"net/http"

	"github.com/Znakous/template/internal/generated"
	"github.com/Znakous/template/internal/http/domainerror"
	"github.com/Znakous/template/internal/http/respond"
	getcontract "github.com/Znakous/template/internal/transport/trip/get"
)

type Handler struct {
	trips  getcontract.TripsUsecase
	logger *slog.Logger
}

func New(trips getcontract.TripsUsecase, logger *slog.Logger) *Handler {
	return &Handler{trips: trips, logger: logger}
}

func (h *Handler) GetTrip(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	t, err := h.trips.Get(r.Context(), tripID)
	if err != nil {
		domainerror.Write(w, r, h.logger, err)
		return
	}
	respond.JSON(w, http.StatusOK, fromTrip(t))
}
