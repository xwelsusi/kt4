package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCacheSetGet(t *testing.T) {
	c := NewCache()
	c.Set("1", []byte(`{"order_uid":"1"}`))

	data, ok := c.Get("1")
	if !ok || string(data) != `{"order_uid":"1"}` {
		t.Fatal("кэш вернул не то, что положили")
	}

	_, ok = c.Get("нет такого")
	if ok {
		t.Fatal("кэш нашёл id, которого нет")
	}
}

func TestOrderHandlerFound(t *testing.T) {
	cache.Set("abc", []byte(`{"order_uid":"abc"}`))
	req := httptest.NewRequest("GET", "/order?id=abc", nil)
	rec := httptest.NewRecorder()

	orderHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("ждали 200, получили %d", rec.Code)
	}
}

func TestOrderHandlerNotFound(t *testing.T) {
	req := httptest.NewRequest("GET", "/order?id=нет", nil)
	rec := httptest.NewRecorder()

	orderHandler(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("ждали 404, получили %d", rec.Code)
	}
}
