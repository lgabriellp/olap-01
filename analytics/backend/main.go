package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/rs/cors"
)

// The table name in ClickHouse
const tableName = "event"

// A list of queryable columns to prevent SQL injection on column names.
var validColumns = map[string]bool{
	"event_time":    true,
	"event_type":    true,
	"product_id":    true,
	"category_id":   true,
	"category_code": true,
	"brand":         true,
	"price":         true,
	"user_id":       true,
	"user_session":  true,
}

// QueryRequest represents the JSON body for the query endpoint.
type QueryRequest struct {
	Filters []map[string]interface{} `json:"filters"`
	Limit   int                      `json:"limit"`
	Offset  int                      `json:"offset"`
}

// TimeSeriesPoint represents a single data point for the time series chart.
type TimeSeriesPoint struct {
	Day   string  `json:"day"`
	Group *string `json:"group"`
	Count uint64  `json:"count"`
}

// Event represents a single row from the 'events' table.
type Event struct {
	EventTime    time.Time  `json:"event_time"`
	EventType    string     `json:"event_type"`
	ProductID    uint64     `json:"product_id"`
	CategoryID   uint64     `json:"category_id"`
	CategoryCode *string    `json:"category_code"`
	Brand        *string    `json:"brand"`
	Price        float32    `json:"price"`
	UserID       uint64     `json:"user_id"`
	UserSession  *uuid.UUID `json:"user_session"`
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, using environment variables")
	}

	if len(os.Args) > 1 {
		handleCLI(os.Args[1:])
	} else {
		runServer()
	}
}

func runServer() {
	// Database connection
	conn := connectToClickHouse()
	defer conn.Close()

	// HTTP Server setup
	mux := http.NewServeMux()
	mux.HandleFunc("/api/timeseries", timeSeriesHandler(conn))
	mux.HandleFunc("/api/query", queryHandler(conn))
	mux.HandleFunc("/api/distinct_values", distinctValuesHandler(conn))

	// CORS middleware
	c := cors.New(cors.Options{
		AllowedOrigins: []string{"http://localhost:3000"},
		AllowedMethods: []string{"GET", "POST", "OPTIONS"},
		AllowedHeaders: []string{"Content-Type"},
	})
	handler := c.Handler(mux)

	log.Println("Starting server on :8080")
	if err := http.ListenAndServe(":8080", handler); err != nil {
		log.Fatalf("could not start server: %v", err)
	}
}

func connectToClickHouse() clickhouse.Conn {
	host := os.Getenv("CLICKHOUSE_HOST")
	if host == "" {
		host = "localhost"
	}
	port := os.Getenv("CLICKHOUSE_PORT")
	if port == "" {
		port = "9000"
	}
	user := os.Getenv("CLICKHOUSE_USER")
	if user == "" {
		user = "admin"
	}
	password := os.Getenv("CLICKHOUSE_PASSWORD")
	if password == "" {
		password = "admin"
	}
	database := os.Getenv("CLICKHOUSE_DB")
	if database == "" {
		database = "default"
	}

	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%s", host, port)},
		Auth: clickhouse.Auth{
			Database: database,
			Username: user,
			Password: password,
		},
	})
	if err != nil {
		log.Fatalf("could not connect to ClickHouse: %v", err)
	}

	if err := conn.Ping(context.Background()); err != nil {
		if exception, ok := err.(*clickhouse.Exception); ok {
			log.Fatalf("[%d] %s \n%s\n", exception.Code, exception.Message, exception.StackTrace)
		}
		log.Fatalf("ping failed: %v", err)
	}

	log.Println("Successfully connected to ClickHouse")
	return conn
}

func timeSeriesHandler(conn clickhouse.Conn) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			log.Printf("Method not allowed: %s", r.Method)
			http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
			return
		}

		var req QueryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			log.Printf("Invalid request body: %v", err)
			http.Error(w, fmt.Sprintf("Invalid request body: %v", err), http.StatusBadRequest)
			return
		}

		whereClause, args, err := buildWhereClause(req.Filters)
		if err != nil {
			log.Printf("Failed to build query: %v", err)
			http.Error(w, fmt.Sprintf("Failed to build query: %v", err), http.StatusBadRequest)
			return
		}

		// Get min and max time to determine bucket size
		var minTime, maxTime time.Time
		timeRangeQuery := fmt.Sprintf("SELECT min(event_time), max(event_time) FROM %s %s", tableName, whereClause)
		err = conn.QueryRow(r.Context(), timeRangeQuery, args...).Scan(&minTime, &maxTime)
		if err != nil {
			log.Printf("Query failed for time range: %v", err)
			http.Error(w, fmt.Sprintf("Query failed for time range: %v", err), http.StatusInternalServerError)
			return
		}

		// ClickHouse returns unix epoch start for min/max on empty/filtered-to-empty sets.
		if minTime.Equal(maxTime) && minTime.Year() <= 1970 {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]TimeSeriesPoint{})
			return
		}

		// Calculate interval
		const numBuckets = 40
		var intervalSeconds int64 = 1
		if maxTime.After(minTime) {
			timeDiffSeconds := maxTime.Sub(minTime).Seconds()
			if timeDiffSeconds > 0 {
				// Use rounding to get a bucket size that results in approximately 40 buckets.
				intervalSeconds = int64((timeDiffSeconds / numBuckets) + 0.5)
			}
		}
		if intervalSeconds < 1 {
			intervalSeconds = 1
		}

		timeBucketExpression := fmt.Sprintf("toStartOfInterval(event_time, INTERVAL %d SECOND)", intervalSeconds)

		groupByField := r.URL.Query().Get("groupBy")
		var query string
		if groupByField != "" && validColumns[groupByField] {
			query = fmt.Sprintf(
				"SELECT %s AS day, toString(%s) as grp, count(*) AS count FROM %s %s GROUP BY day, grp ORDER BY day",
				timeBucketExpression, groupByField, tableName, whereClause,
			)
		} else {
			query = fmt.Sprintf(
				"SELECT %s AS day, NULL as grp, count(*) AS count FROM %s %s GROUP BY day ORDER BY day",
				timeBucketExpression, tableName, whereClause,
			)
		}

		rows, err := conn.Query(r.Context(), query, args...)
		if err != nil {
			log.Printf("Query failed for time series: %v", err)
			http.Error(w, fmt.Sprintf("Query failed: %v", err), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		var results []TimeSeriesPoint
		for rows.Next() {
			var day time.Time
			var group *string
			var count uint64
			if err := rows.Scan(&day, &group, &count); err != nil {
				log.Printf("Failed to scan row for time series: %v", err)
				http.Error(w, fmt.Sprintf("Failed to scan row: %v", err), http.StatusInternalServerError)
				return
			}

			format := "2006-01-02"
			if intervalSeconds < 86400 { // less than a day
				format = "2006-01-02 15:04"
			}

			results = append(results, TimeSeriesPoint{
				Day:   day.Format(format),
				Group: group,
				Count: count,
			})
		}

		if err := rows.Err(); err != nil {
			log.Printf("Error during rows iteration for time series: %v", err)
			http.Error(w, fmt.Sprintf("Error during rows iteration: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(results)
	}
}

func queryHandler(conn clickhouse.Conn) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			log.Printf("Method not allowed: %s", r.Method)
			http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
			return
		}

		var req QueryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			log.Printf("Invalid request body: %v", err)
			http.Error(w, fmt.Sprintf("Invalid request body: %v", err), http.StatusBadRequest)
			return
		}

		// Build query
		whereClause, args, err := buildWhereClause(req.Filters)
		if err != nil {
			log.Printf("Failed to build query: %v", err)
			http.Error(w, fmt.Sprintf("Failed to build query: %v", err), http.StatusBadRequest)
			return
		}

		limit := req.Limit
		if limit <= 0 {
			limit = 50 // default limit
		}
		offset := req.Offset
		if offset < 0 {
			offset = 0
		}

		query := fmt.Sprintf("SELECT * FROM %s %s ORDER BY event_time DESC LIMIT %d OFFSET %d", tableName, whereClause, limit, offset)

		// Execute query
		rows, err := conn.Query(r.Context(), query, args...)
		if err != nil {
			log.Printf("Query failed: %v", err)
			http.Error(w, fmt.Sprintf("Query failed: %v", err), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		// Scan results
		var events []Event
		for rows.Next() {
			var e Event
			if err := rows.Scan(
				&e.EventTime, &e.EventType, &e.ProductID, &e.CategoryID,
				&e.CategoryCode, &e.Brand, &e.Price, &e.UserID, &e.UserSession,
			); err != nil {
				log.Printf("Failed to scan row: %v", err)
				http.Error(w, fmt.Sprintf("Failed to scan row: %v", err), http.StatusInternalServerError)
				return
			}
			events = append(events, e)
		}
		if err := rows.Err(); err != nil {
			log.Printf("Error during rows iteration: %v", err)
			http.Error(w, fmt.Sprintf("Error during rows iteration: %v", err), http.StatusInternalServerError)
			return
		}

		// Ensure we return an empty array instead of null if there are no events.
		if events == nil {
			events = make([]Event, 0)
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(events)
	}
}

func buildWhereClause(filters []map[string]interface{}) (string, []interface{}, error) {
	if len(filters) == 0 {
		return "", nil, nil
	}

	var disjunctions []string
	var allArgs []interface{}

	for _, conjunction := range filters {
		var conjunctions []string
		var conjunctionArgs []interface{}

		for key, value := range conjunction {
			parts := strings.Split(key, "__")
			if len(parts) != 2 {
				return "", nil, fmt.Errorf("invalid filter key: %s", key)
			}
			column, operatorStr := parts[0], parts[1]

			if !validColumns[column] {
				return "", nil, fmt.Errorf("invalid column name: %s", column)
			}

			var operator string
			switch operatorStr {
			case "eq":
				operator = "="
			case "gt":
				operator = ">"
			case "gte":
				operator = ">="
			case "lt":
				operator = "<"
			case "lte":
				operator = "<="
			case "like":
				operator = "LIKE"
			case "in":
				operator = "IN"
			default:
				return "", nil, fmt.Errorf("unsupported operator: %s", operatorStr)
			}

			conjunctions = append(conjunctions, fmt.Sprintf("%s %s ?", column, operator))
			conjunctionArgs = append(conjunctionArgs, value)
		}

		if len(conjunctions) > 0 {
			disjunctions = append(disjunctions, "("+strings.Join(conjunctions, " AND ")+")")
			allArgs = append(allArgs, conjunctionArgs...)
		}
	}

	if len(disjunctions) > 0 {
		return "WHERE " + strings.Join(disjunctions, " OR "), allArgs, nil
	}

	return "", nil, nil
}

func distinctValuesHandler(conn clickhouse.Conn) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			log.Printf("Method not allowed: %s", r.Method)
			http.Error(w, "Only GET method is allowed", http.StatusMethodNotAllowed)
			return
		}

		field := r.URL.Query().Get("field")
		if field == "" {
			log.Printf("Missing 'field' query parameter")
			http.Error(w, "Missing 'field' query parameter", http.StatusBadRequest)
			return
		}

		if !validColumns[field] {
			log.Printf("Invalid column name: %s", field)
			http.Error(w, "Invalid column name", http.StatusBadRequest)
			return
		}

		// Use a reasonable limit to avoid fetching too much data for high-cardinality fields.
		query := fmt.Sprintf("SELECT DISTINCT %s FROM %s WHERE %s IS NOT NULL LIMIT 1000", field, tableName, field)

		rows, err := conn.Query(r.Context(), query)
		if err != nil {
			log.Printf("Query failed for distinct values: %v", err)
			http.Error(w, fmt.Sprintf("Query failed: %v", err), http.StatusInternalServerError)
			return
		}
		defer rows.Close()

		var values []string
		for rows.Next() {
			var val string
			if err := rows.Scan(&val); err != nil {
				log.Printf("Failed to scan row for distinct values: %v", err)
				http.Error(w, fmt.Sprintf("Failed to scan row: %v", err), http.StatusInternalServerError)
				return
			}
			values = append(values, val)
		}

		if err := rows.Err(); err != nil {
			log.Printf("Error during rows iteration for distinct values: %v", err)
			http.Error(w, fmt.Sprintf("Error during rows iteration: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(values)
	}
}
