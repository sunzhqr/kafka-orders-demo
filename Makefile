migrate-up:
	psql postgres://postgres:postgres@localhost:5432/ordersdb -f db/schema.sql

run-server:
	go run cmd/server/main.go

run-producer:
	go run cmd/producer/main.go

check-web:
	curl http://localhost:8081/order/b563feb7b2b84b6test
