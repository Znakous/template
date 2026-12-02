package finish

import (
	"log/slog"
	"net/http"

	"github.com/Znakous/template/internal/generated"
	"github.com/Znakous/template/internal/http/domainerror"
	"github.com/Znakous/template/internal/http/respond"
	finishcontract "github.com/Znakous/template/internal/transport/trip/finish"
)

type Handler struct {
	trips  finishcontract.TripsUsecase
	logger *slog.Logger
}

func New(trips finishcontract.TripsUsecase, logger *slog.Logger) *Handler {
	return &Handler{trips: trips, logger: logger}
}

func (h *Handler) FinishTrip(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	t, err := h.trips.Finish(r.Context(), tripID)
	if err != nil {
		domainerror.Write(w, r, h.logger, err)
		return
	}
	respond.JSON(w, http.StatusOK, fromTrip(t))
}
