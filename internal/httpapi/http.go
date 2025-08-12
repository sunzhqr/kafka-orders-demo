package httpapi

import (
	"encoding/json"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/sunzhqr/kafka-orders-demo/internal/cache"
	"github.com/sunzhqr/kafka-orders-demo/internal/repo"
)

type Server struct {
	cache *cache.Cache
	repo  *repo.Repo
	mux   *chi.Mux
}

func New(cache *cache.Cache, repo *repo.Repo) *Server {
	mux := chi.NewRouter()
	server := &Server{
		cache: cache,
		repo:  repo,
		mux:   mux,
	}

	mux.Get("/order/{id}", server.getOrder)
	mux.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Health Check correct!"))
	})
	fs := http.FileServer(http.Dir("./web"))
	mux.Handle("/", fs)
	return server
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) getOrder(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if id == "" {
		http.Error(w, "id is required", http.StatusBadRequest)
		return
	}

	if order, ok := s.cache.Get(id); ok {
		_ = json.NewEncoder(w).Encode(order)
		return
	}

	// Если нет в кэше, то идем в БД
	order, err := s.repo.GetOrder(r.Context(), id)
	if err != nil {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(order)
	return
}
