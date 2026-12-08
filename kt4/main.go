package main

import (
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"sync"
	"time"
	_ "github.com/lib/pq"
	"github.com/nats-io/stan.go"
)

const (
	dbURL       = "postgres://orders_user:orders_pass@localhost:5432/orders_db?sslmode=disable"
	natsURL     = "nats://localhost:4222"
	clusterID   = "test-cluster"
	clientID    = "orders-service"
	subject     = "orders"
	durableName = "orders-service-durable"
)

type Cache struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func NewCache() *Cache {
	return &Cache{data: make(map[string][]byte)}
}

func (c *Cache) Set(id string, value []byte) { 
	c.mu.Lock()
	c.data[id] = value
	c.mu.Unlock()
}

func (c *Cache) Get(id string) ([]byte, bool) {
	c.mu.RLock()
	value, ok := c.data[id]
	c.mu.RUnlock()
	return value, ok
}

var db *sql.DB
var cache = NewCache()

func saveOrder(id string, data []byte) error {
	_, err := db.Exec(
		"INSERT INTO orders (order_uid, data) VALUES ($1, $2) ON CONFLICT (order_uid) DO NOTHING",
		id, string(data),
	)
	return err
}

func loadCache() error {
	rows, err := db.Query("SELECT order_uid, data::text FROM orders")
	if err != nil {
		return err
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		var id, data string
		if err := rows.Scan(&id, &data); err != nil {
			return err
		}
		cache.Set(id, []byte(data))
		count++
	}
	log.Println("Кэш восстановлен из postgres, заказов:", count)
	return rows.Err()
}

type OrderID struct {
	OrderUID string `json:"order_uid"`
}

func handleMessage(m *stan.Msg) {
	var o OrderID
	if err := json.Unmarshal(m.Data, &o); err != nil || o.OrderUID == "" {
		log.Println("Некорректное сообщение, пропускаем:", err)
		m.Ack()
		return
	}

	if err := saveOrder(o.OrderUID, m.Data); err != nil {
		log.Println("Ошибка записи в postgres:", err)
		return
	}

	cache.Set(o.OrderUID, m.Data)
	m.Ack()
	log.Println("Заказ сохранён:", o.OrderUID)
}

func orderHandler(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	data, ok := cache.Get(id)
	if !ok {
		http.Error(w, "заказ не найден", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(data)
}

func main() {
	var err error

	db, err = sql.Open("postgres", dbURL)
	if err != nil {
		log.Fatal(err)
	}
	if err = db.Ping(); err != nil {
		log.Fatal("Нет связи с postgres: ", err)
	}

	if err = loadCache(); err != nil {
		log.Fatal(err)
	}

	sc, err := stan.Connect(clusterID, clientID, stan.NatsURL(natsURL))
	if err != nil {
		log.Fatal("Нет связи с nats-streaming: ", err)
	}
	defer sc.Close()

	_, err = sc.Subscribe(
		subject,
		handleMessage,
		stan.DurableName(durableName),
		stan.SetManualAckMode(),
		stan.AckWait(30*time.Second),
		stan.DeliverAllAvailable(),
	)
	if err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/order", orderHandler)
	http.Handle("/", http.FileServer(http.Dir("static")))
	log.Println("Сервер запущен на http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
