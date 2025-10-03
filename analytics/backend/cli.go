package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
)

func handleCLI(args []string) {
	if len(args) == 0 {
		fmt.Println("Usage: go run . <command> [options]")
		fmt.Println("\nRun from the 'analytics/backend' directory.")
		fmt.Println("Example: go run . cross-sell --user-id=123 --time=\"2023-01-01 12:00:00\"")
		fmt.Println("\nCommands: server, load-data, cross-sell, alternatives, discovery")
		os.Exit(1)
	}

	command := args[0]
	restArgs := args[1:]

	switch command {
	case "server":
		serverCmd := flag.NewFlagSet("server", flag.ExitOnError)
		serverCmd.Parse(restArgs)
		runServer()
	case "load-data":
		loadDataCmd := flag.NewFlagSet("load-data", flag.ExitOnError)
		loadDataCmd.Parse(restArgs)
		loadData()
	case "cross-sell":
		crossSellCmd := flag.NewFlagSet("cross-sell", flag.ExitOnError)
		userID := crossSellCmd.Int("user-id", 0, "The ID of the user to get recommendations for.")
		pointInTime := crossSellCmd.String("time", "", "The reference time for recommendations (e.g., '2019-11-01 00:00:00').")
		crossSellCmd.Parse(restArgs)
		if *userID == 0 || *pointInTime == "" {
			fmt.Println("Error: --user-id and --time are required.")
			crossSellCmd.Usage()
			os.Exit(1)
		}
		crossSell(*userID, *pointInTime)
	case "alternatives":
		alternativesCmd := flag.NewFlagSet("alternatives", flag.ExitOnError)
		userID := alternativesCmd.Int("user-id", 0, "The ID of the user to get recommendations for.")
		pointInTime := alternativesCmd.String("time", "", "The reference time for recommendations (e.g., '2019-11-01 00:00:00').")
		alternativesCmd.Parse(restArgs)
		if *userID == 0 || *pointInTime == "" {
			fmt.Println("Error: --user-id and --time are required.")
			alternativesCmd.Usage()
			os.Exit(1)
		}
		alternatives(*userID, *pointInTime)
	case "discovery":
		discoveryCmd := flag.NewFlagSet("discovery", flag.ExitOnError)
		userID := discoveryCmd.Int("user-id", 0, "The ID of the user to get recommendations for.")
		pointInTime := discoveryCmd.String("time", "", "The reference time for recommendations (e.g., '2019-11-01 00:00:00').")
		discoveryCmd.Parse(restArgs)
		if *userID == 0 || *pointInTime == "" {
			fmt.Println("Error: --user-id and --time are required.")
			discoveryCmd.Usage()
			os.Exit(1)
		}
		discovery(*userID, *pointInTime)
	default:
		fmt.Printf("Unknown command: %s\n", command)
		os.Exit(1)
	}
}

func loadData() {
	conn := connectToClickHouse()
	defer conn.Close()
	ctx := context.Background()

	log.Println("Successfully connected to ClickHouse!")

	log.Printf("Dropping table '%s' if it exists...", tableName)
	if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
		log.Fatalf("Failed to drop table: %v", err)
	}

	log.Printf("Creating table '%s' with an optimal schema...", tableName)
	createStmt := fmt.Sprintf(`
		CREATE TABLE %s (
			event_time      DateTime,
			event_type      LowCardinality(String),
			product_id      UInt64,
			category_id     UInt64,
			category_code   LowCardinality(Nullable(String)),
			brand           LowCardinality(Nullable(String)),
			price           Float32,
			user_id         UInt64,
			user_session    Nullable(UUID)
		) ENGINE = MergeTree()
		ORDER BY (event_time, product_id, user_id)`, tableName)
	if err := conn.Exec(ctx, createStmt); err != nil {
		log.Fatalf("Failed to create table: %v", err)
	}
	log.Printf("Table '%s' created successfully.", tableName)

	csvFiles, err := filepath.Glob("data/*.csv")
	if err != nil {
		log.Fatalf("Failed to find CSV files: %v", err)
	}
	if len(csvFiles) == 0 {
		log.Println("No CSV files found in 'data/' directory.")
		return
	}

	log.Printf("Found %d CSV file(s) to insert.", len(csvFiles))

	totalRowsInserted := 0
	batchSize := 50000

	for _, filePath := range csvFiles {
		log.Printf("Processing and inserting data from: %s", filePath)
		file, err := os.Open(filePath)
		if err != nil {
			log.Printf("Warning: could not open file %s: %v", filePath, err)
			continue
		}
		defer file.Close()

		reader := csv.NewReader(file)
		reader.Read() // Skip header

		batch, err := conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tableName))
		if err != nil {
			log.Fatalf("failed to prepare batch: %v", err)
		}

		for {
			record, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				log.Printf("Warning: error reading row: %v", err)
				continue
			}

			// Parse and transform data
			eventTimeStr := strings.TrimSuffix(record[0], " UTC")
			eventTime, _ := time.Parse("2006-01-02 15:04:05", eventTimeStr)
			eventType := record[1]
			productID, _ := strconv.ParseUint(record[2], 10, 64)
			categoryID, _ := strconv.ParseUint(record[3], 10, 64)
			var categoryCode *string
			if record[4] != "" {
				categoryCode = &record[4]
			}
			var brand *string
			if record[5] != "" {
				brand = &record[5]
			}
			price, _ := strconv.ParseFloat(record[6], 32)
			userID, _ := strconv.ParseUint(record[7], 10, 64)
			var userSession *uuid.UUID
			if record[8] != "" {
				parsedUUID, err := uuid.Parse(record[8])
				if err == nil {
					userSession = &parsedUUID
				}
			}

			if err := batch.Append(eventTime, eventType, productID, categoryID, categoryCode, brand, float32(price), userID, userSession); err != nil {
				log.Fatalf("failed to append row to batch: %v", err)
			}

			if batch.Rows() >= batchSize {
				if err := batch.Send(); err != nil {
					log.Fatalf("failed to send batch: %v", err)
				}
				totalRowsInserted += batch.Rows()
				log.Printf("Inserted %d rows. Total inserted so far: %d", batch.Rows(), totalRowsInserted)
				batch, err = conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tableName))
				if err != nil {
					log.Fatalf("failed to prepare new batch: %v", err)
				}
			}
		}

		if batch.Rows() > 0 {
			if err := batch.Send(); err != nil {
				log.Fatalf("failed to send final batch: %v", err)
			}
			totalRowsInserted += batch.Rows()
			log.Printf("Inserted %d rows. Total inserted so far: %d", batch.Rows(), totalRowsInserted)
		}
	}
	log.Println("\nData insertion complete.")

	var count uint64
	if err := conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s", tableName)).Scan(&count); err != nil {
		log.Fatalf("failed to verify row count: %v", err)
	}

	if count == uint64(totalRowsInserted) {
		log.Printf("Verification successful: Table '%s' contains %d rows.", tableName, count)
	} else {
		log.Printf("Verification failed: Mismatch in row count. Inserted %d rows, but table '%s' contains %d rows.", totalRowsInserted, tableName, count)
	}
}

func crossSell(userID int, pointInTime string) {
	conn := connectToClickHouse()
	defer conn.Close()
	log.Printf("Getting cross-sell recommendations for user %d...", userID)
	query := `
        WITH
            target_product_id AS (
                SELECT product_id
                FROM event
                WHERE user_id = ? AND event_type = 'view' AND event_time < ?
                ORDER BY event_time DESC
                LIMIT 1
            ),
            sessions_with_target_product AS (
                SELECT DISTINCT user_session
                FROM event
                WHERE product_id = (SELECT product_id FROM target_product_id)
                  AND event_type = 'purchase'
                  AND event_time < ?
                  AND user_session IS NOT NULL
            )
        SELECT
            product_id,
            any(category_code),
            any(brand),
            count() AS co_purchase_count
        FROM event
        WHERE user_session IN (SELECT user_session FROM sessions_with_target_product)
          AND event_type = 'purchase'
          AND event_time < ?
          AND product_id != (SELECT product_id FROM target_product_id)
        GROUP BY product_id
        ORDER BY co_purchase_count DESC
        LIMIT 10;
    `
	rows, err := conn.Query(context.Background(), query, userID, pointInTime, pointInTime, pointInTime)
	if err != nil {
		log.Fatalf("Failed to get recommendations: %v", err)
	}
	defer rows.Close()

	writer := newTabWriter()
	fmt.Fprintln(writer, "Product ID\tCategory\tBrand\tCo-purchase Count")
	for rows.Next() {
		var productID uint64
		var categoryCode, brand *string
		var count uint64
		if err := rows.Scan(&productID, &categoryCode, &brand, &count); err != nil {
			log.Fatalf("Failed to scan row: %v", err)
		}
		fmt.Fprintf(writer, "%d\t%s\t%s\t%d\n", productID, derefString(categoryCode), derefString(brand), count)
	}
	writer.Flush()
}

func alternatives(userID int, pointInTime string) {
	conn := connectToClickHouse()
	defer conn.Close()
	log.Printf("Getting alternative recommendations for user %d...", userID)
	query := `
        WITH
            last_viewed_product AS (
                SELECT
                    product_id,
                    category_id,
                    price
                FROM event
                WHERE user_id = ? AND event_type = 'view' AND event_time < ?
                ORDER BY event_time DESC
                LIMIT 1
            )
        SELECT
            product_id,
            any(category_code),
            any(brand),
            count() AS popularity_score
        FROM event
        WHERE category_id = (SELECT category_id FROM last_viewed_product)
          AND event_type = 'view'
          AND event_time < ?
          AND product_id != (SELECT product_id FROM last_viewed_product)
          AND price BETWEEN (SELECT price FROM last_viewed_product) * 0.8 AND (SELECT price FROM last_viewed_product) * 1.2
        GROUP BY product_id
        ORDER BY popularity_score DESC
        LIMIT 10;
    `
	rows, err := conn.Query(context.Background(), query, userID, pointInTime, pointInTime)
	if err != nil {
		log.Fatalf("Failed to get recommendations: %v", err)
	}
	defer rows.Close()

	writer := newTabWriter()
	fmt.Fprintln(writer, "Product ID\tCategory\tBrand\tPopularity Score")
	for rows.Next() {
		var productID uint64
		var categoryCode, brand *string
		var count uint64
		if err := rows.Scan(&productID, &categoryCode, &brand, &count); err != nil {
			log.Fatalf("Failed to scan row: %v", err)
		}
		fmt.Fprintf(writer, "%d\t%s\t%s\t%d\n", productID, derefString(categoryCode), derefString(brand), count)
	}
	writer.Flush()
}

func discovery(userID int, pointInTime string) {
	conn := connectToClickHouse()
	defer conn.Close()
	log.Printf("Getting discovery recommendations for user %d...", userID)
	query := `
        WITH
            target_user_views AS (
                SELECT DISTINCT product_id
                FROM event
                WHERE user_id = ?
                  AND event_type = 'view'
                  AND event_time < ?
            ),
            similar_users AS (
                SELECT DISTINCT user_id
                FROM event
                WHERE product_id IN (SELECT product_id FROM target_user_views)
                  AND user_id != ?
                  AND event_type = 'view'
                  AND event_time < ?
                LIMIT 1000
            )
        SELECT
            product_id,
            any(category_code),
            any(brand),
            count(DISTINCT user_id) AS recommendation_score
        FROM event
        WHERE user_id IN (SELECT user_id FROM similar_users)
          AND event_type = 'view'
          AND product_id NOT IN (SELECT product_id FROM target_user_views)
          AND event_time < ?
        GROUP BY product_id
        ORDER BY recommendation_score DESC
        LIMIT 10;
    `
	rows, err := conn.Query(context.Background(), query, userID, pointInTime, userID, pointInTime, pointInTime)
	if err != nil {
		log.Fatalf("Failed to get recommendations: %v", err)
	}
	defer rows.Close()

	writer := newTabWriter()
	fmt.Fprintln(writer, "Product ID\tCategory\tBrand\tRecommendation Score")
	for rows.Next() {
		var productID uint64
		var categoryCode, brand *string
		var count uint64
		if err := rows.Scan(&productID, &categoryCode, &brand, &count); err != nil {
			log.Fatalf("Failed to scan row: %v", err)
		}
		fmt.Fprintf(writer, "%d\t%s\t%s\t%d\n", productID, derefString(categoryCode), derefString(brand), count)
	}
	writer.Flush()
}

func newTabWriter() *tabwriter.Writer {
	return tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
}

func derefString(s *string) string {
	if s != nil {
		return *s
	}
	return "NULL"
}
